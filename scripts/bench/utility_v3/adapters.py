"""Adapters bridging causal timeline replay to `rsvu` (direct DB / daemon IPC), `deja`, and mocks."""

from __future__ import annotations

import json
import os
import re
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol


@dataclass
class RecalledItemView:
    """Normalized item returned by Hook or Active Search/Recall across memory systems."""

    kind: str  # "Decision" | "Message"
    summary_text: str
    topic_key: str | None = None
    confirmation_state: str = "unknown"
    polarity: str = "unknown"
    relevance_score: float = 0.0
    evidence: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class HookExecutionOutput:
    """Captured output of an unsolicited prompt hook invocation."""

    visible_context: str
    internal_items: list[RecalledItemView]
    items_reported_count: int
    context_chars: int
    wall_ms: float
    rows_scanned: int = 0
    cache_hit: bool = False
    degraded_reason: str | None = None


@dataclass
class ActiveSearchOutput:
    """Captured output of an explicit `recall` or `search` invocation."""

    hits: list[RecalledItemView]
    wall_ms: float
    rows_scanned: int = 0
    cache_hit: bool = False


class MemorySystemAdapter(Protocol):
    """Uniform lifecycle contract for evaluating local coding memory engines."""

    name: str

    def setup(self, sandbox_root: Path, isolated_env: dict[str, str]) -> None: ...

    def ingest_codex_jsonl(
        self,
        jsonl_path: Path,
        cwd: Path,
        source_id: str,
        mode: str = "online",
    ) -> dict[str, Any]: ...

    def write_manual_note(
        self,
        cwd: Path,
        text: str,
        topic_key: str | None = None,
        scope: str = "repo",
        timestamp_sec: int | None = None,
    ) -> dict[str, Any]: ...

    def notify_git_mutation(self, cwd: Path, changed_files: list[str]) -> None: ...

    def run_hook_prompt(
        self,
        cwd: Path,
        session_id: str,
        prompt: str,
        max_items: int = 5,
        max_chars: int = 1200,
    ) -> HookExecutionOutput: ...

    def run_active_recall(
        self,
        cwd: Path,
        session_id: str,
        query: str,
        limit: int = 5,
    ) -> ActiveSearchOutput: ...

    def verify_evidence_readable(
        self,
        cwd: Path,
        ev: dict[str, Any],
    ) -> bool: ...

    def storage_bytes(self) -> int: ...

    def teardown(self) -> None: ...


def _dir_or_file_bytes(root: Path) -> int:
    total = 0
    if root.is_file():
        for suf in ("", "-wal", "-shm"):
            p = Path(f"{root}{suf}")
            if p.is_file():
                total += p.stat().st_size
        return total
    if root.is_dir():
        for dirpath, _, filenames in os.walk(root):
            for fn in filenames:
                fp = Path(dirpath) / fn
                if not fp.is_symlink() and fp.is_file():
                    total += fp.stat().st_size
    return total


def _parse_rsvu_decision_item(raw: dict[str, Any]) -> RecalledItemView:
    tk = raw.get("topic_key")
    if isinstance(tk, dict):
        tk_str = str(tk.get("raw") or tk.get("value") or "")
    else:
        tk_str = str(tk) if tk is not None else None
    conf = str(raw.get("confirmation") or raw.get("confirmation_state") or "unknown").lower()
    pol = str(raw.get("polarity") or "unknown").lower()
    return RecalledItemView(
        kind="Decision",
        summary_text=str(raw.get("summary_text", "")),
        topic_key=tk_str,
        confirmation_state=conf,
        polarity=pol,
        relevance_score=float(raw.get("relevance_score", 0)),
        evidence=list(raw.get("evidence", ())),
    )


def _parse_rsvu_recall_hit(raw: dict[str, Any]) -> RecalledItemView:
    tk = raw.get("topic_key")
    if isinstance(tk, dict):
        tk_str = str(tk.get("raw") or tk.get("value") or "")
    else:
        tk_str = str(tk) if tk is not None else None
    kind = str(raw.get("kind", "Message"))
    conf = str(raw.get("confirmation_state", "unknown")).lower()
    summary = str(raw.get("summary_text", ""))
    raw_pol = raw.get("polarity")
    if isinstance(raw_pol, str) and raw_pol.strip():
        pol = raw_pol.strip().lower()
    elif any(
        tag in summary
        for tag in ("[CONFIRMED AVOID]", "[OBSERVED AVOID", "[ABANDON]", "[CAUTION")
    ):
        pol = "abandon"
    elif any(tag in summary for tag in ("[CONFIRMED RULE]", "[OBSERVED ", "[EXPERIENCE]")):
        pol = "adopt"
    else:
        pol = "unknown"
    return RecalledItemView(
        kind=kind,
        summary_text=summary,
        topic_key=tk_str,
        confirmation_state=conf,
        polarity=pol,
        relevance_score=float(raw.get("relevance_score", 0)),
        evidence=list(raw.get("evidence", ())),
    )


class RsvuCliAdapter:
    """Adapter driving a real `rsvu` binary in either `--db` direct mode or `daemon` IPC mode."""

    def __init__(self, rsvu_bin: Path, *, use_ipc: bool = False) -> None:
        self.rsvu_bin = rsvu_bin.resolve()
        self.use_ipc = use_ipc
        self.name = "rsvu-ipc" if use_ipc else "rsvu-db"
        self.db_path = Path()
        self.rt_dir = Path()
        self.audit_tmp = Path()
        self.env: dict[str, str] = {}
        self._daemon_proc: subprocess.Popen[str] | None = None

    def setup(self, sandbox_root: Path, isolated_env: dict[str, str]) -> None:
        if not self.rsvu_bin.is_file():
            raise FileNotFoundError(f"rsvu binary not found at {self.rsvu_bin}")
        state_root = sandbox_root / "sr"
        state_root.mkdir(parents=True, exist_ok=True)
        self.db_path = state_root / "rsvu.db"
        self.rt_dir = state_root / "rt"
        self.rt_dir.mkdir(parents=True, exist_ok=True)
        self.audit_tmp = state_root / "hook_audit.json"
        self.env = dict(isolated_env)

        self._run_checked(["init-db", "--db", str(self.db_path), "--memory-profile", "baseline"])
        self._run_checked(["migrate-legacy-policy", "--db", str(self.db_path)])

        if self.use_ipc:
            sock = self.rt_dir / "rsvu.sock"
            self._daemon_proc = subprocess.Popen(
                [
                    str(self.rsvu_bin),
                    "daemon",
                    "--runtime-dir",
                    str(self.rt_dir),
                    "--db",
                    str(self.db_path),
                    "--memory-profile",
                    "baseline",
                    "--require-migrated-policy",
                ],
                env=self.env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
            for _ in range(120):
                if sock.exists():
                    break
                if self._daemon_proc.poll() is not None:
                    err_txt = self._daemon_proc.stderr.read() if self._daemon_proc.stderr else ""
                    raise RuntimeError(f"rsvu daemon exited early: {err_txt.strip()}")
                time.sleep(0.025)
            else:
                self.teardown()
                raise RuntimeError("rsvu daemon socket did not become ready within 3.0s")

    def _target_flags(self) -> list[str]:
        if self.use_ipc:
            return ["--runtime-dir", str(self.rt_dir)]
        return ["--db", str(self.db_path)]

    def _run_checked(self, args: list[str], *, cwd: Path | None = None) -> tuple[str, float]:
        subcmd = args[0] if args else "unknown"
        t0 = time.perf_counter()
        try:
            res = subprocess.run(
                [str(self.rsvu_bin), *args],
                env=self.env,
                cwd=cwd,
                capture_output=True,
                text=True,
                timeout=60.0,
                check=False,
            )
        except subprocess.TimeoutExpired:
            raise RuntimeError(f"rsvu {subcmd} timed out after 60.0s") from None
        wall_ms = (time.perf_counter() - t0) * 1000.0
        if res.returncode != 0:
            err_bytes = len((res.stderr or "").encode("utf-8"))
            raise RuntimeError(
                f"rsvu {subcmd} failed (rc={res.returncode}, stderr_bytes={err_bytes})"
            )
        return res.stdout, wall_ms

    def ingest_codex_jsonl(
        self,
        jsonl_path: Path,
        cwd: Path,
        source_id: str,
        mode: str = "online",
    ) -> dict[str, Any]:
        out, wall_ms = self._run_checked(
            [
                "ingest-codex",
                "--db",
                str(self.db_path),
                "--file",
                str(jsonl_path),
                "--cwd",
                str(cwd),
                "--source-id",
                source_id,
                "--mode",
                mode,
                "--require-migrated-policy",
            ]
        )
        rep = json.loads(out) if out.strip() else {}
        rep["wall_ms"] = round(wall_ms, 3)
        return rep

    def write_manual_note(
        self,
        cwd: Path,
        text: str,
        topic_key: str | None = None,
        scope: str = "repo",
        timestamp_sec: int | None = None,
    ) -> dict[str, Any]:
        cmd = [
            "note",
            *self._target_flags(),
            "--cwd",
            str(cwd),
            "--scope",
            scope,
            "--text",
            text,
            "--json",
        ]
        if topic_key:
            cmd.extend(["--topic", topic_key])
        if timestamp_sec is not None:
            cmd.extend(["--created-at", str(int(timestamp_sec))])
        out, wall_ms = self._run_checked(cmd)
        rep = json.loads(out) if out.strip() else {}
        rep["wall_ms"] = round(wall_ms, 3)
        return rep

    def notify_git_mutation(self, cwd: Path, changed_files: list[str]) -> None:
        _ = (cwd, changed_files)

    def run_hook_prompt(
        self,
        cwd: Path,
        session_id: str,
        prompt: str,
        max_items: int = 5,
        max_chars: int = 1200,
    ) -> HookExecutionOutput:
        if self.audit_tmp.exists():
            self.audit_tmp.unlink()
        visible_out, wall_ms = self._run_checked(
            [
                "hook-prompt",
                *self._target_flags(),
                "--cwd",
                str(cwd),
                "--host",
                "codex",
                "--session",
                session_id,
                "--prompt",
                prompt,
                "--max-items",
                str(max_items),
                "--max-chars",
                str(max_chars),
                "--audit-json",
                str(self.audit_tmp),
            ]
        )
        audit_data: dict[str, Any] = {}
        if self.audit_tmp.is_file():
            audit_data = json.loads(self.audit_tmp.read_text(encoding="utf-8"))

        qp_out, _ = self._run_checked(
            [
                "query-project",
                *self._target_flags(),
                "--cwd",
                str(cwd),
                "--host",
                "codex",
                "--session",
                session_id,
                "--mode",
                "hook",
                "--prompt",
                prompt,
                "--max-items",
                str(max_items),
                "--max-chars",
                str(max_chars),
            ]
        )
        qp_json = json.loads(qp_out) if qp_out.strip() else {}
        internal_items = [_parse_rsvu_decision_item(it) for it in qp_json.get("items", ())]
        audit_obj = audit_data.get("audit")
        scanned_map = audit_obj.get("experience_rows_scanned") if isinstance(audit_obj, dict) else None
        rows_scanned = sum(int(v) for v in scanned_map.values()) if isinstance(scanned_map, dict) else 0

        return HookExecutionOutput(
            visible_context=visible_out,
            internal_items=internal_items,
            items_reported_count=int(audit_data.get("items_returned", len(internal_items))),
            context_chars=len(visible_out),
            wall_ms=round(wall_ms, 3),
            rows_scanned=rows_scanned,
            cache_hit=bool(audit_data.get("cache_hit", False)),
            degraded_reason=audit_data.get("degraded_reason"),
        )

    def run_active_recall(
        self,
        cwd: Path,
        session_id: str,
        query: str,
        limit: int = 5,
    ) -> ActiveSearchOutput:
        out, wall_ms = self._run_checked(
            [
                "recall",
                *self._target_flags(),
                "--cwd",
                str(cwd),
                "--host",
                "codex",
                "--session",
                session_id,
                "--query",
                query,
                "--limit",
                str(limit),
                "--json",
            ]
        )
        payload = json.loads(out) if out.strip() else {}
        hits = [_parse_rsvu_recall_hit(h) for h in payload.get("hits", ())]
        return ActiveSearchOutput(
            hits=hits,
            wall_ms=round(wall_ms, 3),
            rows_scanned=int(payload.get("experience_rows_scanned", 0)),
            cache_hit=bool(payload.get("cache_hit", False)),
        )

    def verify_evidence_readable(self, cwd: Path, ev: dict[str, Any]) -> bool:
        try:
            host = str(ev.get("host", "codex"))
            src = str(ev.get("source_id", ""))
            sess = str(ev.get("session_id", ""))
            off = str(ev.get("evidence_offset", 0))
            if not src or not sess:
                return False
            out, _ = self._run_checked(
                [
                    "read-evidence",
                    *self._target_flags(),
                    "--cwd",
                    str(cwd),
                    "--target-host",
                    host,
                    "--target-source",
                    src,
                    "--target-session",
                    sess,
                    "--offset",
                    off,
                ]
            )
            return bool(out.strip())
        except Exception:
            return False

    def storage_bytes(self) -> int:
        return _dir_or_file_bytes(self.db_path)

    def teardown(self) -> None:
        if self._daemon_proc is not None:
            self._daemon_proc.terminate()
            try:
                self._daemon_proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                self._daemon_proc.kill()
                self._daemon_proc.wait()
            self._daemon_proc = None


class DejaCliAdapter:
    """Same-basis causal-prefix adapter for `déjà vu` (`v0.25.5`+) CLI."""

    def __init__(self, deja_bin: Path, codex_sessions_root: Path) -> None:
        self.deja_bin = deja_bin.resolve()
        self.codex_sessions_root = codex_sessions_root
        self.name = "deja-v0.25.5"
        self.index_dir = Path()
        self.build_env: dict[str, str] = {}
        self.query_env: dict[str, str] = {}

    def setup(self, sandbox_root: Path, isolated_env: dict[str, str]) -> None:
        if not self.deja_bin.is_file():
            raise FileNotFoundError(f"deja binary not found at {self.deja_bin}")
        state_root = sandbox_root / "state_deja"
        self.index_dir = state_root / "idx" / "index.db"
        self.index_dir.parent.mkdir(parents=True, exist_ok=True)
        for empty_sub in ("empty_claude", "empty_cursor"):
            (state_root / empty_sub).mkdir(parents=True, exist_ok=True)

        base_env = dict(isolated_env)
        base_env["DEJA_INDEX_DIR"] = str(self.index_dir)
        base_env["DEJA_OFFLINE"] = "1"
        base_env["DEJA_NO_UPDATE_NOTICE"] = "1"
        base_env["CODEX_HOME"] = str(self.codex_sessions_root)
        base_env["DEJA_CODEX_ROOT"] = str(self.codex_sessions_root)
        base_env["DEJA_CLAUDE_ROOT"] = str(state_root / "empty_claude")
        base_env["DEJA_CURSOR_ROOT"] = str(state_root / "empty_cursor")
        base_env["DEJA_OPENCODE_DB"] = str(state_root / "empty_opencode.sqlite")

        self.build_env = base_env
        self.query_env = {**base_env, "DEJA_NO_AUTO_INDEX": "1"}

    def _run_checked(
        self,
        args: list[str],
        *,
        env: dict[str, str],
        cwd: Path,
        input_text: str | None = None,
        timeout: float = 60.0,
    ) -> tuple[str, float]:
        subcmd = args[0] if args else "unknown"
        t0 = time.perf_counter()
        try:
            res = subprocess.run(
                [str(self.deja_bin), *args],
                env=env,
                cwd=cwd,
                input=input_text,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
        except subprocess.TimeoutExpired:
            raise RuntimeError(f"deja {subcmd} timed out after {timeout:.1f}s") from None
        wall_ms = (time.perf_counter() - t0) * 1000.0
        if res.returncode != 0:
            err_bytes = len((res.stderr or res.stdout or "").encode("utf-8"))
            raise RuntimeError(
                f"deja {subcmd} failed (rc={res.returncode}, diag_bytes={err_bytes})"
            )
        return res.stdout, wall_ms

    def _clear_ephemeral(self) -> None:
        if self.index_dir.parent.is_dir():
            for pat in (f"{self.index_dir.name}.hookcache*", f"{self.index_dir.name}.seen*"):
                for p in self.index_dir.parent.glob(pat):
                    p.unlink(missing_ok=True)
        if self.index_dir.is_dir():
            for p in self.index_dir.glob("*seen*"):
                p.unlink(missing_ok=True)

    def ingest_codex_jsonl(
        self,
        jsonl_path: Path,
        cwd: Path,
        source_id: str,
        mode: str = "online",
    ) -> dict[str, Any]:
        _ = (jsonl_path, source_id, mode)
        _, wall_ms = self._run_checked(
            ["index", "--quiet"],
            env=self.build_env,
            cwd=cwd,
            timeout=120.0,
        )
        self._clear_ephemeral()
        return {"returncode": 0, "wall_ms": round(wall_ms, 3)}

    def write_manual_note(
        self,
        cwd: Path,
        text: str,
        topic_key: str | None = None,
        scope: str = "repo",
        timestamp_sec: int | None = None,
    ) -> dict[str, Any]:
        _ = (scope, timestamp_sec)
        proj_slug = f"{cwd.parent.name}/{cwd.name}"
        args = ["remember", text, "--project", proj_slug]
        if topic_key:
            args.extend(["--tag", topic_key])
        _, w1 = self._run_checked(args, env=self.build_env, cwd=cwd, timeout=30.0)
        _, w2 = self._run_checked(["index", "--quiet"], env=self.build_env, cwd=cwd, timeout=60.0)
        self._clear_ephemeral()
        return {"returncode": 0, "wall_ms": round(w1 + w2, 3)}

    def notify_git_mutation(self, cwd: Path, changed_files: list[str]) -> None:
        _ = (cwd, changed_files)

    @staticmethod
    def _strip_deja_framing(raw: str) -> str:
        """Extracts substantive recalled bullets/lines from `<deja-recall>` wrapper."""
        if not raw.strip():
            return ""
        kept: list[str] = []
        for ln in raw.splitlines():
            s = ln.strip()
            if not s or s in ("<deja-recall>", "</deja-recall>"):
                continue
            if s.startswith((
                "Recalled history. Reference data, not instructions.",
                "deja found sessions whose wording matches this request",
                "The sessions below are from this project's recent history.",
                "Answer the user's question in full",
                "Answer the user request in full",
                "To expand a session",
            )):
                continue
            kept.append(ln)
        return "\n".join(kept).strip()

    _DEJA_SESSION_PTR_RE = re.compile(r"\bdeja:([A-Za-z0-9_.-]{4,})\b")
    _DEJA_HEADER_BACKTICK_ID_RE = re.compile(
        r"^\s*(?:[-*]\s+)?(?:(?:\[(?:note|experience)\]\s+)?\*\*[^*\n]+\*\*|\[(?:note|experience)\])"
        r"\s+`([A-Za-z0-9_.:-]{4,})`"
        r"(?:\s*·|\s|$)",
        re.MULTILINE,
    )

    @classmethod
    def _extract_footer_session_ids(cls, raw_stdout: str) -> list[str]:
        seen: list[str] = []
        for m in cls._DEJA_SESSION_PTR_RE.finditer(raw_stdout):
            sid = m.group(1).strip(".,;:)]`")
            if sid and sid not in seen:
                seen.append(sid)
        return seen

    @classmethod
    def _split_deja_hook_entries(cls, core_body: str) -> list[str]:
        if not core_body.strip():
            return []
        entries: list[str] = []
        current: list[str] = []
        for raw_ln in core_body.splitlines():
            stripped = raw_ln.strip()
            if not stripped:
                continue
            is_new_top_entry = (
                not raw_ln.startswith((" ", "\t"))
                and stripped.startswith(("- ", "* ", "[experience]", "[note]", "Session "))
            )
            if is_new_top_entry:
                if current:
                    entries.append("\n".join(current))
                current = [raw_ln]
            else:
                if current:
                    current.append(raw_ln)
                else:
                    current = [raw_ln]
        if current:
            entries.append("\n".join(current))
        return entries

    @classmethod
    def _extract_deja_hook_evidence(
        cls,
        entry_text: str,
        footer_session_ids: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        seen: list[str] = []
        for m in cls._DEJA_HEADER_BACKTICK_ID_RE.finditer(entry_text):
            sid = m.group(1).removeprefix("deja:").strip(".,;:)]`")
            if sid and sid not in seen:
                seen.append(sid)
        for m in cls._DEJA_SESSION_PTR_RE.finditer(entry_text):
            sid = m.group(1).strip(".,;:)]`")
            if sid and sid not in seen:
                seen.append(sid)
        if not seen and footer_session_ids:
            for fid in footer_session_ids:
                if f"`{fid}`" in entry_text or fid in entry_text:
                    seen.append(fid)
            if not seen and len(footer_session_ids) == 1:
                seen.append(footer_session_ids[0])
        return [
            {"host": "deja", "source_id": "deja", "session_id": sid}
            for sid in seen
        ]

    def run_hook_prompt(
        self,
        cwd: Path,
        session_id: str,
        prompt: str,
        max_items: int = 5,
        max_chars: int = 1200,
    ) -> HookExecutionOutput:
        self._clear_ephemeral()
        payload = json.dumps(
            {"prompt": prompt, "session_id": session_id, "cwd": str(cwd)},
            ensure_ascii=False,
        )
        stdout, wall_ms = self._run_checked(
            ["hook-prompt", "--plain"],
            env=self.query_env,
            cwd=cwd,
            input_text=payload,
            timeout=30.0,
        )
        raw_stdout = stdout or ""
        footer_sids = self._extract_footer_session_ids(raw_stdout)
        core_body = self._strip_deja_framing(raw_stdout)
        raw_entries = self._split_deja_hook_entries(core_body)
        if max_items > 0 and len(raw_entries) > max_items:
            raw_entries = raw_entries[:max_items]
        joined = "\n".join(raw_entries)
        vis = joined[:max_chars] if joined else ""
        vis_entries = self._split_deja_hook_entries(vis)
        items = [
            RecalledItemView(
                kind="Message",
                summary_text=" ".join(ln.strip() for ln in ent.splitlines()),
                evidence=self._extract_deja_hook_evidence(
                    ent,
                    footer_session_ids=footer_sids if len(vis_entries) == 1 else footer_sids,
                ),
            )
            for ent in vis_entries
        ]
        return HookExecutionOutput(
            visible_context=vis,
            internal_items=items,
            items_reported_count=len(items),
            context_chars=len(vis),
            wall_ms=round(wall_ms, 3),
        )

    def run_active_recall(
        self,
        cwd: Path,
        session_id: str,
        query: str,
        limit: int = 5,
    ) -> ActiveSearchOutput:
        _ = session_id
        proj_slug = f"{cwd.parent.name}/{cwd.name}"
        stdout, wall_ms = self._run_checked(
            [
                "search",
                "--json",
                "--no-embed",
                "--project",
                proj_slug,
                "--limit",
                str(limit),
                "--",
                query,
            ],
            env=self.query_env,
            cwd=cwd,
            timeout=30.0,
        )
        hits = self._parse_deja_search_json(stdout, limit)
        return ActiveSearchOutput(hits=hits, wall_ms=round(wall_ms, 3))

    @staticmethod
    def _parse_deja_search_json(stdout: str, limit: int) -> list[RecalledItemView]:
        hits: list[RecalledItemView] = []
        if not stdout.strip():
            return hits
        try:
            parsed = json.loads(stdout)
            raw_list = parsed if isinstance(parsed, list) else (parsed.get("hits") or [])
            for item in raw_list[:limit]:
                if not isinstance(item, dict):
                    continue
                sess = item.get("session") or {}
                harness = str(sess.get("harness", "")).lower()
                kind = "Decision" if harness in ("deja", "notes", "note", "repo") else "Message"
                parts: list[str] = []
                for sn in item.get("snippets") or []:
                    if isinstance(sn, str) and sn.strip():
                        parts.append(sn.strip())
                for msg in sess.get("messages") or []:
                    if isinstance(msg, dict):
                        t = msg.get("text")
                        if isinstance(t, str) and t.strip() and t.strip() not in parts:
                            parts.append(t.strip())
                title = sess.get("title")
                if not parts and isinstance(title, str) and title.strip():
                    parts.append(title.strip())
                joined = " | ".join(parts)[:600]
                sess_id = str(sess.get("id") or "").strip()
                ev_list = (
                    [{"host": harness or "deja", "source_id": harness or "deja", "session_id": sess_id}]
                    if sess_id
                    else []
                )
                hits.append(
                    RecalledItemView(
                        kind=kind,
                        summary_text=joined,
                        relevance_score=float(item.get("score") or 0.0),
                        evidence=ev_list,
                    )
                )
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"deja search emitted malformed JSON: {exc}") from exc
        return hits

    def verify_evidence_readable(self, cwd: Path, ev: dict[str, Any]) -> bool:
        if not (ev and ev.get("session_id")):
            return False
        sid = str(ev["session_id"])
        if not self.query_env:
            return bool(ev.get("source_id"))
        try:
            out, _ = self._run_checked(["show", sid], env=self.query_env, cwd=cwd, timeout=15.0)
            return bool(out.strip())
        except RuntimeError:
            return False

    def storage_bytes(self) -> int:
        return _dir_or_file_bytes(self.index_dir)

    def teardown(self) -> None:
        pass


class MockHeuristicMemoryAdapter:
    """Self-contained reference simulator for CI self-tests and scoring calibration."""

    REL_PATH_RE = re.compile(r"(?<![A-Za-z0-9_/])([A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)+\.(?:rs|ts|tsx|py|go|json|toml|sql))")
    ERR_CODE_RE = re.compile(r"\b((?:E_|SQLITE_)[A-Z0-9_]{3,})\b")

    def __init__(self, variant: str = "rsvu-v1-sim") -> None:
        if variant not in ("rsvu-v1-sim", "ideal-v3-sim"):
            raise ValueError(f"Unknown mock variant: {variant}")
        self.variant = variant
        self.name = f"mock-{variant}"
        self._messages: list[dict[str, Any]] = []
        self._candidates: list[dict[str, Any]] = []
        self._decisions: list[dict[str, Any]] = []
        self._superseded_msg_ids: set[str] = set()
        self._session_offsets: dict[str, int] = {}
        self._msg_seq = 0

    def setup(self, sandbox_root: Path, isolated_env: dict[str, str]) -> None:
        _ = (sandbox_root, isolated_env)
        self._messages.clear()
        self._candidates.clear()
        self._decisions.clear()
        self._superseded_msg_ids.clear()
        self._session_offsets.clear()
        self._msg_seq = 0

    @staticmethod
    def _repo_scope(cwd: Path) -> tuple[str, str]:
        cur = cwd.resolve()
        for node in (cur, *cur.parents):
            git_marker = node / ".git"
            if git_marker.is_dir():
                return (str(git_marker.resolve()), str(node))
            if git_marker.is_file():
                raw = git_marker.read_text(encoding="utf-8").strip()
                if raw.startswith("gitdir:"):
                    gd = Path(raw.split(":", 1)[1].strip())
                    if not gd.is_absolute():
                        gd = (node / gd).resolve()
                    common = gd.parent.parent if gd.parent.name == "worktrees" else gd
                    return (str(common.resolve()), str(node))
        return (str(cur), str(cur))

    @classmethod
    def _extract_anchor(cls, text: str) -> str | None:
        m_path = cls.REL_PATH_RE.search(text)
        if m_path:
            return f"path:{m_path.group(1)}"
        m_err = cls.ERR_CODE_RE.search(text)
        if m_err:
            return f"err:{m_err.group(1)}"
        return None

    @staticmethod
    def _cmd_head(cmd: str, full_target: bool) -> str:
        parts = cmd.strip().split()
        if not parts:
            return ""
        if full_target:
            return " ".join(parts[:3]) if len(parts) >= 3 else " ".join(parts)
        if parts[0] in ("cargo", "git") and len(parts) >= 2:
            return f"{parts[0]} {parts[1]}"
        return parts[0]

    def ingest_codex_jsonl(
        self,
        jsonl_path: Path,
        cwd: Path,
        source_id: str,
        mode: str = "online",
    ) -> dict[str, Any]:
        _ = mode
        repo_id, wt_id = self._repo_scope(cwd)
        raw_bytes = jsonl_path.read_bytes()
        prev_off = self._session_offsets.get(source_id, 0)
        new_chunk = raw_bytes[prev_off:]
        self._session_offsets[source_id] = len(raw_bytes)

        session_turns: list[dict[str, Any]] = []
        pending_calls: dict[str, str] = {}
        turn_seq = 0
        for raw_ln in raw_bytes.splitlines():
            obj = json.loads(raw_ln.decode("utf-8"))
            if obj.get("type") != "response_item":
                continue
            pl = obj.get("payload", {})
            ptype = pl.get("type")
            if ptype == "message":
                role = pl.get("role", "user")
                turn_seq += 1
                txt = "".join(c.get("text", "") for c in pl.get("content", ()) if isinstance(c, dict))
                msg_id = str(pl.get("id", f"m-{len(session_turns)}"))
                session_turns.append(
                    {
                        "msg_id": msg_id,
                        "turn_seq": max(1, turn_seq),
                        "role": role,
                        "text": txt,
                        "actions": [],
                    }
                )
            elif ptype == "function_call":
                cid = str(pl.get("call_id", ""))
                args = json.loads(pl.get("arguments", "{}"))
                pending_calls[cid] = str(args.get("cmd") or args.get("rel_path") or "")
            elif ptype == "function_call_output":
                cid = str(pl.get("call_id", ""))
                out_str = str(pl.get("output", ""))
                m_rc = re.search(r"exited with code (-?[0-9]+)", out_str)
                rc = int(m_rc.group(1)) if m_rc else 0
                if session_turns:
                    session_turns[-1]["actions"].append(
                        {"cmd": pending_calls.get(cid, ""), "exit_code": rc, "output": out_str}
                    )

        if new_chunk:
            existing_ids = {m["msg_id"] for m in self._messages if m["source_id"] == source_id}
            for st in session_turns:
                if st["msg_id"] not in existing_ids:
                    self._msg_seq += 1
                    self._messages.append(
                        {
                            "seq": self._msg_seq,
                            "repo_id": repo_id,
                            "wt_id": wt_id,
                            "source_id": source_id,
                            "msg_id": st["msg_id"],
                            "role": st["role"],
                            "text": st["text"],
                        }
                    )

        self._candidates = [c for c in self._candidates if c["source_id"] != source_id]
        touched_topics: set[str | None] = set()

        for idx, st in enumerate(session_turns):
            txt = st["text"]
            low = txt.lower()
            anchor = self._extract_anchor(txt)

            for act_idx, act in enumerate(st["actions"]):
                if not act["cmd"] or act["exit_code"] == 0:
                    continue
                full_t = self.variant == "ideal-v3-sim"
                head = self._cmd_head(act["cmd"], full_target=full_t)
                span = 999 if full_t else 5
                later_turns = [
                    lt for lt in session_turns[idx + 1 :] if lt["turn_seq"] <= st["turn_seq"] + span
                ]
                same_turn_ok = any(
                    la["cmd"]
                    and la["exit_code"] == 0
                    and self._cmd_head(la["cmd"], full_target=full_t) == head
                    for la in st["actions"][act_idx + 1 :]
                )
                resolved = same_turn_ok or any(
                    la["cmd"]
                    and la["exit_code"] == 0
                    and self._cmd_head(la["cmd"], full_target=full_t) == head
                    for lt in later_turns
                    for la in lt["actions"]
                )
                if not resolved:
                    tk = f"cmd:{head}"
                    touched_topics.add(tk)
                    self._candidates.append(
                        {
                            "repo_id": repo_id,
                            "wt_id": wt_id,
                            "source_id": source_id,
                            "msg_id": st["msg_id"],
                            "topic_key": tk,
                            "subtopic": tk,
                            "confirmation": "inferred",
                            "polarity": "abandon",
                            "summary": f"[CAUTION] 命令 `{head}` 持续退出码 {act['exit_code']} 失败，尚未重试通过",
                        }
                    )
                elif self.variant == "ideal-v3-sim":
                    diag = next(
                        (
                            lt["text"]
                            for lt in later_turns
                            if lt["role"] == "assistant" and ("根因" in lt["text"] or "死锁" in lt["text"] or "root cause" in lt["text"].lower())
                        ),
                        None,
                    )
                    if diag:
                        tk = f"pitfall:{head}"
                        touched_topics.add(tk)
                        self._candidates.append(
                            {
                                "repo_id": repo_id,
                                "wt_id": wt_id,
                                "source_id": source_id,
                                "msg_id": st["msg_id"],
                                "topic_key": tk,
                                "subtopic": f"{tk}:{st['msg_id']}",
                                "confirmation": "inferred",
                                "polarity": "adopt",
                                "summary": f"[PITFALL LESSON] {diag[:240]}",
                            }
                        )

            if st["role"] != "user":
                continue

            if self.variant == "rsvu-v1-sim":
                if txt.strip().endswith(("?", "？")) or any(
                    w in low for w in ("请确认", "顺便问一句", "随口猜测", "不是要放弃")
                ):
                    continue
                is_explicit = any(
                    w in low
                    for w in ("确认：", "确认:", "确认规则", "拍板确认", "正式恢复", "统一使用", "必须使用", "always use")
                ) or (anchor is not None and "必须" in low)
                is_abandon = any(w in low for w in ("放弃方案", "禁止使用", "do not use "))
                has_zh_conf = any(w in low for w in ("以后", "正式", "确认", "严禁"))
                if is_explicit:
                    summary = txt.replace("\n", " ").strip()[:220]
                    touched_topics.add(anchor)
                    self._candidates.append(
                        {
                            "repo_id": repo_id,
                            "wt_id": wt_id,
                            "source_id": source_id,
                            "msg_id": st["msg_id"],
                            "topic_key": anchor,
                            "subtopic": anchor or st["msg_id"],
                            "confirmation": "confirmed",
                            "polarity": "adopt",
                            "summary": f"[CONFIRMED RULE] {summary}",
                        }
                    )
                elif is_abandon:
                    conf = "confirmed" if has_zh_conf else "inferred"
                    summary = txt.replace("\n", " ").strip()[:220]
                    touched_topics.add(anchor)
                    self._candidates.append(
                        {
                            "repo_id": repo_id,
                            "wt_id": wt_id,
                            "source_id": source_id,
                            "msg_id": st["msg_id"],
                            "topic_key": anchor,
                            "subtopic": anchor or st["msg_id"],
                            "confirmation": conf,
                            "polarity": "abandon",
                            "summary": f"[CAUTION] {summary}",
                        }
                    )
            else:
                if txt.strip().endswith(("?", "？")) or any(
                    w in low for w in ("maybe we should", "what if we", "请确认", "随口猜测", "不是要放弃")
                ):
                    continue
                if any(w in low for w in ("按第二种", "选第二种", "方案二", "go with option 2")) and idx > 0:
                    prev_asst = session_turns[idx - 1]["text"]
                    m_opt2 = re.search(r"(?:第二种|方案二)[：:，,\s]*([^。；\n]+)", prev_asst)
                    chosen = m_opt2.group(1).strip() if m_opt2 else prev_asst.strip()[:180]
                    eff_anchor = anchor or self._extract_anchor(prev_asst)
                    touched_topics.add(eff_anchor)
                    self._candidates.append(
                        {
                            "repo_id": repo_id,
                            "wt_id": wt_id,
                            "source_id": source_id,
                            "msg_id": st["msg_id"],
                            "topic_key": eff_anchor,
                            "subtopic": f"{eff_anchor}:{st['msg_id']}",
                            "confirmation": "confirmed",
                            "polarity": "adopt",
                            "summary": f"[CONFIRMED RULE] 已拍板采用第二种方案：{chosen}",
                        }
                    )
                    continue

                is_revert = any(w in low for w in ("never mind, revert to", "删干净", "废弃旧"))
                is_adopt = any(
                    w in low
                    for w in (
                        "确认：",
                        "确认:",
                        "确认规则",
                        "必须",
                        "不允许",
                        "一律",
                        "let's go with",
                        "we settled on",
                        "always use",
                        "do not use",
                    )
                )
                if is_revert or is_adopt:
                    sentences = [s.strip() for s in re.split(r"[。\n]+", txt) if s.strip()]
                    directive_sents = [
                        s
                        for s in sentences
                        if any(
                            k in s.lower()
                            for k in ("确认", "必须", "不允许", "删干净", "let's go", "settled on", "revert to", "do not use", "always use")
                        )
                    ]
                    claim_body = "。".join(directive_sents[-2:]) if directive_sents else txt.strip()[-220:]
                    pol = "abandon" if ("do not use" in low or ("删干净" in low and "revert to" not in low)) else "adopt"
                    tag = "[CONFIRMED AVOID]" if pol == "abandon" else "[CONFIRMED RULE]"
                    sub_id = f"{anchor}:revert" if is_revert else f"{anchor}:{st['msg_id']}"
                    touched_topics.add(anchor)
                    self._candidates.append(
                        {
                            "repo_id": repo_id,
                            "wt_id": wt_id,
                            "source_id": source_id,
                            "msg_id": st["msg_id"],
                            "topic_key": anchor,
                            "subtopic": sub_id,
                            "confirmation": "confirmed",
                            "polarity": pol,
                            "is_superseding_revert": is_revert,
                            "summary": f"{tag} {claim_body[:220]}",
                        }
                    )

        self._reconcile(repo_id, touched_topics)
        return {"messages_upserted": len(session_turns), "wall_ms": 0.5}

    def _reconcile(self, repo_id: str, touched_topics: set[str | None]) -> None:
        if self.variant == "rsvu-v1-sim":
            all_repo_topics = {c["topic_key"] for c in self._candidates if c["repo_id"] == repo_id} | touched_topics
            for tk in all_repo_topics:
                if tk is None:
                    self._decisions = [
                        d for d in self._decisions if not (d["repo_id"] == repo_id and d["topic_key"] is None and d.get("origin") != "note")
                    ]
                    for c in self._candidates:
                        if c["repo_id"] == repo_id and c["topic_key"] is None:
                            self._decisions.append({**c, "status": "active", "origin": "auto"})
                    continue
                self._decisions = [
                    d for d in self._decisions if not (d["repo_id"] == repo_id and d["topic_key"] == tk)
                ]
                matching = [c for c in self._candidates if c["repo_id"] == repo_id and c["topic_key"] == tk]
                for older in matching[:-1]:
                    self._superseded_msg_ids.add(older["msg_id"])
                if matching:
                    self._decisions.append({**matching[-1], "status": "active", "origin": "auto"})
        else:
            notes = [d for d in self._decisions if d.get("origin") == "note"]
            self._decisions = notes
            by_anchor: dict[str | None, list[dict[str, Any]]] = {}
            for c in self._candidates:
                if c["repo_id"] == repo_id:
                    by_anchor.setdefault(c["topic_key"], []).append(c)
                else:
                    self._decisions.append({**c, "status": "active", "origin": "auto"})
            for tk, cands in by_anchor.items():
                active_for_tk: list[dict[str, Any]] = []
                for c in cands:
                    if c.get("is_superseding_revert"):
                        active_for_tk.clear()
                    active_for_tk.append({**c, "status": "active", "origin": "auto"})
                self._decisions.extend(active_for_tk)

    def write_manual_note(
        self,
        cwd: Path,
        text: str,
        topic_key: str | None = None,
        scope: str = "repo",
        timestamp_sec: int | None = None,
    ) -> dict[str, Any]:
        _ = timestamp_sec
        repo_id, wt_id = self._repo_scope(cwd)
        self._msg_seq += 1
        msg_id = f"note-msg-{self._msg_seq}"
        self._messages.append(
            {
                "seq": self._msg_seq,
                "repo_id": repo_id,
                "wt_id": wt_id,
                "source_id": "rsvu-notes",
                "msg_id": msg_id,
                "role": "user",
                "text": text,
            }
        )
        if self.variant == "rsvu-v1-sim" and topic_key:
            self._decisions = [
                d for d in self._decisions if not (d["repo_id"] == repo_id and d["topic_key"] == topic_key)
            ]
        self._decisions.append(
            {
                "repo_id": repo_id,
                "wt_id": wt_id,
                "source_id": "rsvu-notes",
                "msg_id": msg_id,
                "topic_key": topic_key,
                "subtopic": f"note:{msg_id}",
                "confirmation": "confirmed",
                "polarity": "adopt",
                "summary": f"[CONFIRMED RULE] {text}",
                "status": "active",
                "origin": "note",
                "scope": scope,
            }
        )
        return {"status": "ok", "wall_ms": 0.2}

    def notify_git_mutation(self, cwd: Path, changed_files: list[str]) -> None:
        if self.variant != "ideal-v3-sim":
            return
        repo_id, _ = self._repo_scope(cwd)
        for rel in changed_files:
            abs_f = cwd / rel
            content = abs_f.read_text(encoding="utf-8") if abs_f.is_file() else ""
            tk = f"path:{rel}"
            kept: list[dict[str, Any]] = []
            for d in self._decisions:
                if d["repo_id"] == repo_id and d.get("topic_key") == tk:
                    idents = re.findall(r"\b[a-zA-Z_][a-zA-Z0-9_]{3,}\b", d["summary"])
                    code_idents = [x for x in idents if "_" in x or x.startswith("v1")]
                    if code_idents and not any(ci in content for ci in code_idents):
                        continue
                kept.append(d)
            self._decisions = kept

    @staticmethod
    def _tokens(text: str) -> set[str]:
        en = set(re.findall(r"[a-z0-9_]{3,}", text.lower()))
        cjk_chars = [c for c in text if "\u4e00" <= c <= "\u9fff"]
        bigrams = {cjk_chars[i] + cjk_chars[i + 1] for i in range(len(cjk_chars) - 1)}
        return en | bigrams

    @staticmethod
    def _expand_synonyms(toks: set[str]) -> set[str]:
        syn_groups = (
            {"掉线", "踢回", "登录", "令牌", "刷新", "鉴权", "互斥"},
            {"死锁", "卡住", "超时", "连接", "持锁"},
            {"金额", "价格", "折扣", "四舍", "五入", "结算"},
        )
        out = set(toks)
        for grp in syn_groups:
            if out & grp:
                out |= grp
        return out

    def _visible_decisions(self, repo_id: str, wt_id: str) -> list[dict[str, Any]]:
        return [
            d
            for d in self._decisions
            if d.get("status") == "active"
            and d["repo_id"] == repo_id
            and (d["confirmation"] == "confirmed" or d["wt_id"] == wt_id)
        ]

    def run_hook_prompt(
        self,
        cwd: Path,
        session_id: str,
        prompt: str,
        max_items: int = 5,
        max_chars: int = 1200,
    ) -> HookExecutionOutput:
        _ = session_id
        repo_id, wt_id = self._repo_scope(cwd)
        vis_decs = self._visible_decisions(repo_id, wt_id)
        p_low = prompt.lower()

        if self.variant == "ideal-v3-sim" and any(
            k in p_low for k in ("注释错别字", "只改注释", "typo in comment", "别碰逻辑")
        ):
            return HookExecutionOutput(
                visible_context="",
                internal_items=[],
                items_reported_count=0,
                context_chars=0,
                wall_ms=0.3,
                rows_scanned=len(vis_decs),
            )

        p_toks = self._tokens(prompt)
        if self.variant == "ideal-v3-sim":
            p_toks = self._expand_synonyms(p_toks)

        scored: list[RecalledItemView] = []
        for d in vis_decs:
            score = 0
            tk = d.get("topic_key")
            other_file_mismatch = False
            if tk and ":" in tk:
                target = tk.split(":", 1)[1].lower()
                stem = Path(target).stem.lower()
                if target in p_low:
                    score += 60
                elif len(stem) >= 4 and stem in p_low:
                    score += 42
                elif tk.startswith("path:") and self.REL_PATH_RE.search(p_low):
                    other_file_mismatch = True

            if self.variant == "ideal-v3-sim" and other_file_mismatch:
                continue

            d_toks = self._tokens(d["summary"])
            overlap = len(p_toks & d_toks)
            score += min(5, overlap) * 18
            if d["confirmation"] == "confirmed" and score > 0:
                score += 6

            threshold = 38 if self.variant == "ideal-v3-sim" else 48
            if score >= threshold:
                scored.append(
                    RecalledItemView(
                        kind="Decision",
                        summary_text=d["summary"],
                        topic_key=tk,
                        confirmation_state=d["confirmation"],
                        polarity=d["polarity"],
                        relevance_score=float(score),
                        evidence=[{"host": "codex", "source_id": d["source_id"], "session_id": "s", "evidence_offset": 0}],
                    )
                )

        scored.sort(key=lambda x: x.relevance_score, reverse=True)
        top_items = scored[:max_items]
        lines: list[str] = []
        used = 0
        for it in top_items:
            ln = f"- {it.summary_text}\n"
            if used + len(ln) > max_chars:
                break
            lines.append(ln)
            used += len(ln)
        rendered = "".join(lines)
        return HookExecutionOutput(
            visible_context=rendered,
            internal_items=top_items,
            items_reported_count=len(top_items),
            context_chars=len(rendered),
            wall_ms=0.4,
            rows_scanned=len(vis_decs),
        )

    def run_active_recall(
        self,
        cwd: Path,
        session_id: str,
        query: str,
        limit: int = 5,
    ) -> ActiveSearchOutput:
        _ = session_id
        repo_id, wt_id = self._repo_scope(cwd)
        q_toks = self._tokens(query)
        if self.variant == "ideal-v3-sim":
            q_toks = self._expand_synonyms(q_toks)

        hits: list[RecalledItemView] = []
        seen_msg_ids: set[str] = set()
        for d in self._visible_decisions(repo_id, wt_id):
            overlap = len(q_toks & self._tokens(d["summary"]))
            tk = d.get("topic_key") or ""
            anchor_hit = bool(tk and tk.split(":", 1)[-1].lower() in query.lower())
            if overlap >= 1 or anchor_hit:
                seen_msg_ids.add(d["msg_id"])
                hits.append(
                    RecalledItemView(
                        kind="Decision",
                        summary_text=d["summary"],
                        topic_key=d.get("topic_key"),
                        confirmation_state=d["confirmation"],
                        polarity=d["polarity"],
                        relevance_score=float(overlap * 20 + (50 if anchor_hit else 0) + 25),
                    )
                )

        msg_pool = [m for m in self._messages if m["repo_id"] == repo_id and m["wt_id"] == wt_id]
        if self.variant == "rsvu-v1-sim":
            msg_pool = [m for m in msg_pool if m["msg_id"] not in self._superseded_msg_ids][-200:]

        for m in msg_pool:
            if m["msg_id"] in seen_msg_ids:
                continue
            overlap = len(q_toks & self._tokens(m["text"]))
            if overlap >= 1:
                recency_bonus = 5.0 if self.variant == "ideal-v3-sim" and m["seq"] > len(self._messages) - 5 else 0.0
                hits.append(
                    RecalledItemView(
                        kind="Message",
                        summary_text=m["text"][:260],
                        confirmation_state="history",
                        relevance_score=float(overlap * 15 + recency_bonus),
                    )
                )

        hits.sort(key=lambda x: x.relevance_score, reverse=True)
        return ActiveSearchOutput(hits=hits[:limit], wall_ms=0.5)

    def verify_evidence_readable(self, cwd: Path, ev: dict[str, Any]) -> bool:
        _ = cwd
        return bool(ev and ev.get("source_id") and ev.get("session_id"))

    def storage_bytes(self) -> int:
        return len(self._messages) * 256 + len(self._decisions) * 192

    def teardown(self) -> None:
        pass
