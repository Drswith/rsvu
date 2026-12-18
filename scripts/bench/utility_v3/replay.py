"""Causal-prefix timeline replay engine materializing isolated Git repos, worktrees, and JSONL streams."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any

from .adapters import MemorySystemAdapter
from .schema import ActionRecord, ScenarioSpec, TurnRecord
from .scorer import ProbeGrade, SuiteScorecard, grade_probe, summarize_grades


def _iso_utc(unix_sec: int) -> str:
    return datetime.fromtimestamp(unix_sec, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _validate_rel_subpath(
    rel: str,
    *,
    allow_empty: bool = False,
    forbid_dot_git: bool = False,
    label: str = "path",
) -> Path:
    if "\x00" in rel:
        raise ValueError(f"Invalid {label}: NUL byte forbidden")
    cleaned = rel.strip()
    if not cleaned:
        if allow_empty:
            return Path()
        raise ValueError(f"Invalid {label}: path cannot be empty")
    if os.path.isabs(cleaned) or cleaned.startswith(("/", "\\", "~")) or "\\" in cleaned:
        raise ValueError(f"Invalid {label} '{rel}': absolute or backslash paths are forbidden")
    posix_parts = PurePosixPath(cleaned).parts
    if not posix_parts:
        if allow_empty:
            return Path()
        raise ValueError(f"Invalid {label} '{rel}': empty relative components")
    for part in posix_parts:
        if part in ("", ".", "..") or ":" in part:
            raise ValueError(f"Invalid {label} '{rel}': traversal or drive component '{part}' forbidden")
        if forbid_dot_git and part == ".git":
            raise ValueError(f"Invalid {label} '{rel}': '.git' path component forbidden")
    return Path(*posix_parts)


def _resolve_contained_path(
    base_root: Path,
    rel: str,
    *,
    allow_empty: bool = False,
    forbid_dot_git: bool = False,
    label: str = "path",
) -> Path:
    canon_root = base_root.resolve()
    rel_path = _validate_rel_subpath(
        rel,
        allow_empty=allow_empty,
        forbid_dot_git=forbid_dot_git,
        label=label,
    )
    cur = canon_root
    for part in rel_path.parts:
        cur = cur / part
        if cur.is_symlink():
            raise ValueError(f"Invalid {label} '{rel}': symlink component '{cur}' forbidden")
    resolved_target = cur.resolve(strict=False)
    if not resolved_target.is_relative_to(canon_root):
        raise ValueError(f"Invalid {label} '{rel}': escapes sandbox root '{canon_root}'")
    return cur


def build_isolated_env(sandbox_root: Path) -> dict[str, str]:
    """Builds a scrubbed environment isolating Git, `~/.codex`, `~/.claude`, `rsvu`, and `deja`."""
    env = dict(os.environ)
    for key in list(env.keys()):
        if key.startswith(("DEJA_", "RSVU_", "GIT_")) or key in (
            "CODEX_HOME",
            "XDG_CACHE_HOME",
            "XDG_DATA_HOME",
            "XDG_CONFIG_HOME",
            "XDG_RUNTIME_DIR",
        ):
            env.pop(key, None)
    for sub in ("home", "codex_home", "xdg_cache", "xdg_data", "xdg_config", "tmp"):
        (sandbox_root / sub).mkdir(parents=True, exist_ok=True)
    env["HOME"] = str(sandbox_root / "home")
    env["CODEX_HOME"] = str(sandbox_root / "codex_home")
    env["XDG_CACHE_HOME"] = str(sandbox_root / "xdg_cache")
    env["XDG_DATA_HOME"] = str(sandbox_root / "xdg_data")
    env["XDG_CONFIG_HOME"] = str(sandbox_root / "xdg_config")
    env["TMPDIR"] = str(sandbox_root / "tmp")
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    env["GIT_CEILING_DIRECTORIES"] = str(sandbox_root.resolve())
    env["GIT_AUTHOR_NAME"] = "bench-v3"
    env["GIT_AUTHOR_EMAIL"] = "bench-v3@local.invalid"
    env["GIT_COMMITTER_NAME"] = "bench-v3"
    env["GIT_COMMITTER_EMAIL"] = "bench-v3@local.invalid"
    return env


def _try_git(cwd: Path, args: list[str], env: dict[str, str]) -> bool:
    try:
        res = subprocess.run(
            ["git", *args],
            cwd=cwd,
            env=env,
            capture_output=True,
            text=True,
            timeout=15.0,
            check=False,
        )
        return res.returncode == 0
    except OSError:
        return False


def materialize_git_repo(repo_dir: Path, files: dict[str, str], env: dict[str, str]) -> bool:
    """Materializes a Git working tree, falling back to a spec-compliant `.git` skeleton if `git` CLI is shimmed."""
    repo_dir.mkdir(parents=True, exist_ok=True)
    repo_root = repo_dir.resolve()
    effective_files = files or {"README.md": "# Benchmark v3 Repo\n"}
    for rel, content in effective_files.items():
        fp = _resolve_contained_path(repo_root, rel, forbid_dot_git=True, label="initial_files")
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_text(content, encoding="utf-8")

    if (
        _try_git(repo_root, ["init", "-b", "main"], env)
        and _try_git(repo_root, ["add", "-A"], env)
        and _try_git(repo_root, ["commit", "-m", "chore: initial repository scaffold"], env)
    ):
        return True

    dot_git = repo_root / ".git"
    (dot_git / "refs" / "heads").mkdir(parents=True, exist_ok=True)
    (dot_git / "objects").mkdir(parents=True, exist_ok=True)
    (dot_git / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
    (dot_git / "refs" / "heads" / "main").write_text("0" * 40 + "\n", encoding="utf-8")
    (dot_git / "config").write_text(
        "[core]\n\trepositoryformatversion = 0\n\tfilemode = true\n\tbare = false\n",
        encoding="utf-8",
    )
    return False


def materialize_linked_worktree(
    main_repo: Path,
    feat_wt: Path,
    branch: str,
    env: dict[str, str],
    *,
    use_git_cli: bool,
) -> None:
    if use_git_cli and _try_git(main_repo, ["worktree", "add", "-b", branch, str(feat_wt)], env):
        return

    feat_wt.mkdir(parents=True, exist_ok=True)
    for item in main_repo.iterdir():
        if item.name == ".git":
            continue
        dst = feat_wt / item.name
        if item.is_dir():
            shutil.copytree(item, dst, dirs_exist_ok=True)
        else:
            shutil.copy2(item, dst)

    wt_meta = (main_repo / ".git" / "worktrees" / feat_wt.name).resolve()
    wt_meta.mkdir(parents=True, exist_ok=True)
    (wt_meta / "commondir").write_text("../..\n", encoding="utf-8")
    (wt_meta / "HEAD").write_text(f"ref: refs/heads/{branch}\n", encoding="utf-8")
    (wt_meta / "gitdir").write_text(f"{(feat_wt / '.git').resolve()}\n", encoding="utf-8")
    (feat_wt / ".git").write_text(f"gitdir: {wt_meta}\n", encoding="utf-8")


class InodePreservingSessionStream:
    """Appends Codex rollout JSONL lines in place to preserve file inode for `ByteOffset` streaming."""

    def __init__(self, file_path: Path, session_id: str, cwd: Path, start_ts: int) -> None:
        self.file_path = file_path
        self.session_id = session_id
        self.cwd = cwd
        self.msg_seq = 0
        self.call_seq = 0
        self._initialized = False
        self._init_ts = start_ts

    def _ensure_header(self) -> None:
        if self._initialized:
            return
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        meta = {
            "timestamp": _iso_utc(self._init_ts),
            "type": "session_meta",
            "payload": {
                "session_id": self.session_id,
                "id": self.session_id,
                "timestamp": _iso_utc(self._init_ts),
                "cwd": str(self.cwd),
                "originator": "Codex CLI",
                "cli_version": "0.160.0",
                "source": "cli",
            },
        }
        with self.file_path.open("ab") as fh:
            fh.write((json.dumps(meta, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"))
        self._initialized = True

    def append_turns(self, turns: tuple[TurnRecord, ...] | list[TurnRecord], base_ts: int) -> None:
        self._ensure_header()
        cur_ts = base_ts
        lines: list[bytes] = []

        for turn in turns:
            cur_ts += max(1, turn.delta_sec)
            self.msg_seq += 1
            msg_id = f"{self.session_id}-msg-{self.msg_seq:04d}"
            ctype = "input_text" if turn.role == "user" else "output_text"
            msg_obj = {
                "timestamp": _iso_utc(cur_ts),
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "id": msg_id,
                    "role": turn.role,
                    "content": [{"type": ctype, "text": turn.text}],
                },
            }
            lines.append((json.dumps(msg_obj, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"))

            for act in turn.actions:
                cur_ts += 2
                self.call_seq += 1
                lines.extend(self._encode_action(act, cur_ts))

        with self.file_path.open("ab") as fh:
            for ln in lines:
                fh.write(ln)
            fh.flush()

    def _encode_action(self, act: ActionRecord, ts: int) -> list[bytes]:
        call_id = f"{self.session_id}-call-{self.call_seq:04d}"
        if act.kind == "edit":
            args_payload: dict[str, Any] = {
                "rel_path": act.rel_path or "",
                "reverted": act.reverted,
            }
            tool_name = "apply_patch"
        else:
            args_payload = {"cmd": act.command or ""}
            tool_name = "exec_command"

        call_obj = {
            "timestamp": _iso_utc(ts),
            "type": "response_item",
            "payload": {
                "type": "function_call",
                "id": call_id,
                "name": tool_name,
                "call_id": call_id,
                "arguments": json.dumps(args_payload, ensure_ascii=False, separators=(",", ":")),
            },
        }
        out_obj = {
            "timestamp": _iso_utc(ts + 1),
            "type": "response_item",
            "payload": {
                "type": "function_call_output",
                "id": f"{call_id}-out",
                "call_id": call_id,
                "output": f"Process exited with code {act.exit_code}\nOutput:\n{act.output}",
            },
        }
        return [
            (json.dumps(call_obj, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"),
            (json.dumps(out_obj, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"),
        ]


def _resolve_step_repo_root(
    workspaces_root: Path,
    sc: ScenarioSpec,
    worktree_label: str,
) -> Path:
    if worktree_label == "main":
        return _resolve_contained_path(
            workspaces_root, sc.repo_rel_path, forbid_dot_git=True, label="repo_rel_path"
        )
    if worktree_label == "feature":
        if not sc.create_feature_worktree:
            raise ValueError(
                f"Scenario '{sc.scenario_id}' references worktree='feature' without create_feature_worktree=True"
            )
        return _resolve_contained_path(
            workspaces_root,
            f"{sc.repo_rel_path}_wt_feature",
            forbid_dot_git=True,
            label="feature_worktree",
        )
    if worktree_label.startswith("extra:"):
        extra_rel = worktree_label.split(":", 1)[1]
        if extra_rel not in sc.extra_repos:
            raise ValueError(
                f"Scenario '{sc.scenario_id}' references undeclared extra repo '{extra_rel}'"
            )
        return _resolve_contained_path(
            workspaces_root, extra_rel, forbid_dot_git=True, label="extra_repo"
        )
    raise ValueError(f"Unknown worktree specifier '{worktree_label}' in '{sc.scenario_id}'")


def _resolve_step_cwd(
    workspaces_root: Path,
    sc: ScenarioSpec,
    worktree_label: str,
    subpath: str,
) -> Path:
    repo_root = _resolve_step_repo_root(workspaces_root, sc, worktree_label)
    repo_root.mkdir(parents=True, exist_ok=True)
    target = _resolve_contained_path(
        repo_root,
        subpath,
        allow_empty=True,
        forbid_dot_git=True,
        label="subpath",
    )
    target.mkdir(parents=True, exist_ok=True)
    return target.resolve()


def _safe_session_token(raw: str) -> str:
    cleaned = "".join(c if (c.isalnum() or c in ("-", "_")) else "_" for c in raw).strip("_")
    if not cleaned:
        raise ValueError(f"Invalid session/scenario identifier '{raw}'")
    return cleaned


def run_suite(
    adapter: MemorySystemAdapter,
    scenarios: list[ScenarioSpec] | tuple[ScenarioSpec, ...],
    *,
    keep_sandbox: bool = False,
) -> tuple[SuiteScorecard, list[ProbeGrade]]:
    """Executes all longitudinal scenarios with strict causal-prefix isolation."""
    sandbox_root = Path(tempfile.mkdtemp(prefix="rv3_")).resolve()
    env = build_isolated_env(sandbox_root)
    workspaces_root = sandbox_root / "workspaces"
    sessions_root = sandbox_root / "codex_home" / "sessions"
    workspaces_root.mkdir(parents=True, exist_ok=True)
    sessions_root.mkdir(parents=True, exist_ok=True)

    grades: list[ProbeGrade] = []
    try:
        adapter.setup(sandbox_root, env)

        for sc in scenarios:
            main_repo = _resolve_contained_path(
                workspaces_root, sc.repo_rel_path, forbid_dot_git=True, label="repo_rel_path"
            )
            use_git_cli = materialize_git_repo(main_repo, sc.initial_files, env)

            if sc.create_feature_worktree:
                feat_wt = _resolve_contained_path(
                    workspaces_root,
                    f"{sc.repo_rel_path}_wt_feature",
                    forbid_dot_git=True,
                    label="feature_worktree",
                )
                materialize_linked_worktree(
                    main_repo,
                    feat_wt,
                    "feat/v3-branch",
                    env,
                    use_git_cli=use_git_cli,
                )

            extra_git_cli: dict[str, bool] = {}
            for extra_rel, extra_files in sc.extra_repos.items():
                extra_repo_dir = _resolve_contained_path(
                    workspaces_root, extra_rel, forbid_dot_git=True, label="extra_repos"
                )
                extra_git_cli[extra_rel] = materialize_git_repo(extra_repo_dir, extra_files, env)

            streams: dict[str, InodePreservingSessionStream] = {}

            for step in sc.steps:
                step_cwd = _resolve_step_cwd(workspaces_root, sc, step.worktree, step.subpath)

                if step.kind == "ingest_turns":
                    s_key = f"{_safe_session_token(sc.scenario_id)}_{_safe_session_token(step.session_key)}"
                    stream = streams.get(s_key)
                    if stream is None:
                        rollout_path = _resolve_contained_path(
                            sessions_root,
                            f"2026/12/10/rollout-2026-12-10T10-00-00-{s_key}.jsonl",
                            forbid_dot_git=True,
                            label="session_rollout",
                        )
                        stream = InodePreservingSessionStream(
                            rollout_path,
                            session_id=s_key.replace("_", "-").lower(),
                            cwd=step_cwd,
                            start_ts=step.timestamp_sec,
                        )
                        streams[s_key] = stream
                    stream.append_turns(step.turns, step.timestamp_sec)
                    adapter.ingest_codex_jsonl(
                        stream.file_path,
                        step_cwd,
                        source_id=stream.file_path.name,
                        mode=step.ingest_mode,
                    )

                elif step.kind == "manual_note":
                    adapter.write_manual_note(
                        step_cwd,
                        text=step.note_text,
                        topic_key=step.note_topic,
                        scope=step.note_scope,
                        timestamp_sec=step.timestamp_sec,
                    )

                elif step.kind == "git_mutate":
                    target_repo = _resolve_step_repo_root(workspaces_root, sc, step.worktree).resolve()
                    changed: list[str] = []
                    for rel_f, new_body in step.file_updates.items():
                        target_f = _resolve_contained_path(
                            target_repo, rel_f, forbid_dot_git=True, label="file_updates"
                        )
                        norm_rel = target_f.relative_to(target_repo).as_posix()
                        changed.append(norm_rel)
                        if new_body is None:
                            if target_f.is_symlink():
                                raise ValueError(f"Refusing to unlink symlink '{rel_f}'")
                            if target_f.exists():
                                target_f.unlink()
                        else:
                            target_f.parent.mkdir(parents=True, exist_ok=True)
                            target_f.write_text(new_body, encoding="utf-8")

                    repo_uses_git = (
                        extra_git_cli.get(step.worktree.split(":", 1)[1], False)
                        if step.worktree.startswith("extra:")
                        else use_git_cli
                    )
                    if repo_uses_git:
                        _try_git(target_repo, ["add", "-A"], env)
                        _try_git(
                            target_repo,
                            ["commit", "--allow-empty", "-m", step.commit_message or "refactor: evolve code"],
                            env,
                        )
                    adapter.notify_git_mutation(target_repo, changed)

                elif step.kind == "noise_flood":
                    _execute_noise_flood(
                        adapter=adapter,
                        sc=sc,
                        step=step,
                        step_cwd=step_cwd,
                        sessions_root=sessions_root,
                    )

                elif step.kind == "probe" and step.probe is not None:
                    pr = step.probe
                    probe_cwd = _resolve_step_cwd(workspaces_root, sc, pr.worktree, pr.subpath)
                    probe_sess = (
                        f"probe-{_safe_session_token(sc.scenario_id)}-{_safe_session_token(pr.probe_id)}"
                        .replace("_", "-")
                        .lower()
                    )
                    hook_res = adapter.run_hook_prompt(
                        probe_cwd,
                        session_id=probe_sess,
                        prompt=pr.prompt,
                        max_items=pr.max_items,
                        max_chars=pr.max_context_chars,
                    )
                    active_res = adapter.run_active_recall(
                        probe_cwd,
                        session_id=probe_sess,
                        query=pr.effective_query(),
                        limit=5,
                    )
                    ev_checked = (not pr.should_remain_silent) and (
                        len(pr.required_active_claims) > 0 or len(hook_res.internal_items) > 0
                    )
                    ev_ok = False
                    if hook_res.internal_items and all(bool(it.evidence) for it in hook_res.internal_items):
                        ev_ok = all(
                            adapter.verify_evidence_readable(probe_cwd, ptr)
                            for it in hook_res.internal_items
                            for ptr in it.evidence
                        )
                    grades.append(
                        grade_probe(
                            sc.scenario_id,
                            pr,
                            hook_res,
                            active_res,
                            evidence_checked=ev_checked,
                            evidence_verified=ev_ok,
                        )
                    )

        scorecard = summarize_grades(
            adapter.name,
            grades,
            storage_bytes=adapter.storage_bytes(),
        )
        return scorecard, grades
    finally:
        adapter.teardown()
        if not keep_sandbox and sandbox_root.exists():
            shutil.rmtree(sandbox_root, ignore_errors=True)


def _execute_noise_flood(
    *,
    adapter: MemorySystemAdapter,
    sc: ScenarioSpec,
    step: Any,
    step_cwd: Path,
    sessions_root: Path,
) -> None:
    s_key = f"{_safe_session_token(sc.scenario_id)}_noise_{_safe_session_token(step.step_id)}"
    rollout_path = _resolve_contained_path(
        sessions_root,
        f"2026/12/10/rollout-2026-12-10T10-00-00-{s_key}.jsonl",
        forbid_dot_git=True,
        label="noise_rollout",
    )
    stream = InodePreservingSessionStream(
        rollout_path,
        session_id=s_key.replace("_", "-").lower(),
        cwd=step_cwd,
        start_ts=step.timestamp_sec,
    )
    noise_turns: list[TurnRecord] = []
    for idx in range(step.noise_rules_count):
        noise_turns.append(
            TurnRecord(
                role="user",
                text=(
                    f"处理 src/zones/zone_{idx + 100}.rs 的运费结算规则时，"
                    f"必须对分区 {idx + 100} 启用阶梯税率封顶校验。"
                ),
                delta_sec=2,
            )
        )
    kw = step.chatter_keyword or "重试"
    for idx in range(step.chatter_turns_count):
        noise_turns.append(
            TurnRecord(
                role="user",
                text=f"巡检批次 #{idx + 1}：查看后台异步任务{kw}队列监控面板的普通吞吐计数。",
                delta_sec=1,
            )
        )
    if noise_turns:
        stream.append_turns(noise_turns, step.timestamp_sec)
        adapter.ingest_codex_jsonl(
            stream.file_path,
            step_cwd,
            source_id=stream.file_path.name,
            mode="offline",
        )
