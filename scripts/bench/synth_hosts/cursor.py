"""Statistically calibrated Cursor SQLite (`cursorDiskKV` + `workspaceStorage`) generator (`DRS-223`)."""

from __future__ import annotations

import json
import random
import shutil
import sqlite3
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from synth.profile import load_calibration_profile, pick_weighted, quant
from synth.repos import RepoInfo, build_repo_pool
from synth.text import TOPICS, build_user_or_assistant_message, make_symbol


DEFAULT_CURSOR_PROFILE = Path(__file__).resolve().parent / "cursor_calibration_profile.json"
BASE_TS_MS = 1_765_500_000_000


@dataclass(frozen=True)
class CursorComposerInfo:
    composer_id: str
    repo_idx: int
    repo_name: str
    repo_path: Path
    bubbles: int
    payload_bytes: int


@dataclass(frozen=True)
class CursorCorpusInfo:
    root_dir: Path
    user_dir: Path
    global_db: Path
    workspaces_dir: Path
    repos: tuple[RepoInfo, ...]
    composers: tuple[CursorComposerInfo, ...]
    active_composer: CursorComposerInfo
    total_payload_bytes: int


def _compact(obj: dict[str, Any]) -> str:
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False)


def _build_bubble(
    rng: random.Random,
    cid: str,
    b_idx: int,
    repo: RepoInfo,
    focus_files: tuple[str, ...],
    topic: tuple[str, str, str],
    prof: dict[str, Any],
    ts_ms: int,
) -> tuple[str, str, dict[str, Any]]:
    bc = prof["bubble_composition"]
    act_prof = prof["actions"]
    role = pick_weighted(rng, bc.get("role_shares", {"user": 0.15, "assistant": 0.85}))
    if b_idx == 0:
        role = "user"
    btype = 1 if role == "user" else 2
    sig_share = float(prof["signals"].get("user_decision_signal_share", 0.06))
    with_sig = role == "user" and rng.random() < max(0.05, sig_share)

    txt_q = bc["text_bytes_by_role"].get(role, {"p5": 20, "p50": 80, "p90": 400, "max": 4000})
    has_tf = rng.random() < float(act_prof.get("has_tool_former_share", 0.65))
    # Preserve real assistant sparse-text + action-heavy ratio while always putting text on user bubbles
    want_text = (role == "user") or (not has_tf) or (rng.random() < 0.32)
    text = ""
    if want_text:
        msg_q = {
            "p5": max(20.0, float(txt_q.get("p5", 20.0))),
            "p25": max(40.0, float(txt_q.get("p25", 45.0))),
            "p50": max(80.0, float(txt_q.get("p50", 90.0))),
            "p75": max(160.0, float(txt_q.get("p75", 180.0))),
            "p90": max(320.0, float(txt_q.get("p90", 500.0))),
            "p99": max(1200.0, float(txt_q.get("p99", 2500.0))),
            "max": max(4000.0, float(txt_q.get("max", 12000.0))),
        }
        text = build_user_or_assistant_message(
            rng, role, msg_q, repo, topic, focus_files,
            with_decision_signal=with_sig, with_decision_lifecycle=with_sig and rng.random() < 0.35,
        )

    bid = f"b-{b_idx:05d}"
    key = f"bubbleId:{cid}:{bid}"
    payload: dict[str, Any] = {
        "type": btype,
        "text": text,
        "createdAt": ts_ms,
        "timestamp": ts_ms,
        "workspaceProjectDir": str(repo.path),
    }

    if btype == 2 and has_tf:
        tname = pick_weighted(rng, act_prof.get("tool_name_shares", {"edit_file_v2": 0.4, "run_terminal_command_v2": 0.3, "read_file_v2": 0.3}))
        if tname == "other":
            tname = "edit_file"
        sym = make_symbol(rng, repo)
        rel = rng.choice(focus_files or repo.files)
        reverted = rng.random() < float(act_prof.get("reverted_share", 0.006))
        if "terminal" in tname or "command" in tname or tname in ("bash", "shell"):
            params: dict[str, Any] = {"command": f"cargo test -p {repo.mod} -- {sym}"}
            t_norm = "run_terminal_cmd"
        else:
            params = {"relativeWorkspacePath": rel, "target_file": str(repo.path / rel)}
            t_norm = "edit_file" if ("edit" in tname or "replace" in tname) else tname
        tf_obj: dict[str, Any] = {
            "toolCallId": f"tc-{cid}-{b_idx}",
            "name": t_norm,
            "params": params,
            "status": "reverted" if reverted else "completed",
        }
        if "terminal" in tname:
            tf_obj["result"] = {"exitCode": 1 if rng.random() < 0.08 else 0}
        payload["toolFormerData"] = tf_obj

    return bid, key, payload


def generate_cursor_corpus(
    out_root: Path,
    target_mib: float,
    seed: int,
    profile_path: str | Path | None = None,
) -> CursorCorpusInfo:
    prof = load_calibration_profile(profile_path or DEFAULT_CURSOR_PROFILE)
    rng = random.Random(seed)
    out_root.mkdir(parents=True, exist_ok=True)
    user_dir = out_root / "User"
    ws_dir = out_root / "workspaces"
    if user_dir.exists():
        shutil.rmtree(user_dir)
    if ws_dir.exists():
        shutil.rmtree(ws_dir)
    (user_dir / "globalStorage").mkdir(parents=True, exist_ok=True)
    (user_dir / "workspaceStorage").mkdir(parents=True, exist_ok=True)
    ws_dir.mkdir(parents=True, exist_ok=True)

    target_bytes = int(target_mib * 1024 * 1024)
    n_repos = max(3, min(40, int(round(max(3.0, target_mib / 5.0)))))
    ext_shares = prof["signals"].get("ext_shares") or {"ts": 0.35, "rs": 0.25, "py": 0.2, "md": 0.2}
    repos = build_repo_pool(ws_dir, n_repos, rng, ext_shares)
    repo_weights = [1.0 / ((i + 1.0) ** 1.35) for i in range(len(repos))]
    sess_q = prof["scale"]["session_payload_bytes_quantiles"]
    max_single_comp = max(192 * 1024, int(target_bytes * 0.28))

    global_db = user_dir / "globalStorage" / "state.vscdb"
    conn = sqlite3.connect(str(global_db))
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = OFF")
    conn.execute("CREATE TABLE ItemTable (key TEXT UNIQUE ON CONFLICT REPLACE, value BLOB)")
    conn.execute("CREATE TABLE cursorDiskKV (key TEXT PRIMARY KEY, value TEXT)")

    repo_composers: dict[int, list[dict[str, Any]]] = {r.idx: [] for r in repos}
    composers: list[CursorComposerInfo] = []
    total_payload = 0
    c_idx = 0
    batch_kv: list[tuple[str, str]] = []

    while total_payload < target_bytes:
        repo = rng.choices(repos, weights=repo_weights, k=1)[0]
        raw_sz = int(quant(sess_q, rng.random(), low=32 * 1024, power=1.7))
        comp_target = min(max_single_comp, max(24 * 1024, raw_sz))
        if total_payload + comp_target > target_bytes and len(composers) >= 4:
            comp_target = max(16 * 1024, target_bytes - total_payload)

        cid = f"comp-{seed}-{c_idx:04d}"
        focus_files = tuple(rng.sample(repo.files, min(4, len(repo.files))))
        topic = rng.choice(TOPICS)
        headers: list[dict[str, Any]] = []
        comp_bytes = 0
        b_idx = 0
        created_ms = BASE_TS_MS + c_idx * 120_000

        while comp_bytes < comp_target or b_idx < 2:
            ts_ms = created_ms + b_idx * 3_000
            bid, bkey, bval_obj = _build_bubble(rng, cid, b_idx, repo, focus_files, topic, prof, ts_ms)
            bval_str = _compact(bval_obj)
            batch_kv.append((bkey, bval_str))
            headers.append({"bubbleId": bid, "type": bval_obj["type"]})
            comp_bytes += len(bkey.encode("utf-8")) + len(bval_str.encode("utf-8"))
            b_idx += 1
            if b_idx >= 12000:
                break

        c_obj = {
            "composerId": cid,
            "name": f"{topic[0]} {repo.mod} session {c_idx}",
            "workspacePath": str(repo.path),
            "workspaceIdentifier": {"uri": {"fsPath": str(repo.path), "path": str(repo.path)}},
            "createdAt": created_ms,
            "lastUpdatedAt": created_ms + b_idx * 3_000,
            "fullConversationHeadersOnly": headers,
        }
        ckey = f"composerData:{cid}"
        cval_str = _compact(c_obj)
        batch_kv.append((ckey, cval_str))
        comp_bytes += len(ckey.encode("utf-8")) + len(cval_str.encode("utf-8"))

        if len(batch_kv) >= 2000:
            conn.executemany("INSERT INTO cursorDiskKV(key, value) VALUES(?, ?)", batch_kv)
            batch_kv.clear()

        repo_composers[repo.idx].append({"composerId": cid, "createdAt": created_ms})
        composers.append(
            CursorComposerInfo(
                composer_id=cid,
                repo_idx=repo.idx,
                repo_name=repo.name,
                repo_path=repo.path,
                bubbles=b_idx,
                payload_bytes=comp_bytes,
            )
        )
        total_payload += comp_bytes
        c_idx += 1

    if batch_kv:
        conn.executemany("INSERT INTO cursorDiskKV(key, value) VALUES(?, ?)", batch_kv)
        batch_kv.clear()

    all_comp_list = [item for lst in repo_composers.values() for item in lst]
    conn.execute("INSERT INTO ItemTable(key, value) VALUES(?, ?)", ("composer.composerData", _compact({"allComposers": all_comp_list})))
    conn.commit()
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    conn.close()

    # Create workspaceStorage/<ws>/workspace.json + state.vscdb for deja workspace resolution
    for repo in repos:
        ws_sub = user_dir / "workspaceStorage" / f"ws_{repo.idx:03d}"
        ws_sub.mkdir(parents=True, exist_ok=True)
        (ws_sub / "workspace.json").write_text(_compact({"folder": f"file://{repo.path}"}), encoding="utf-8")
        wconn = sqlite3.connect(str(ws_sub / "state.vscdb"))
        wconn.execute("CREATE TABLE ItemTable (key TEXT UNIQUE ON CONFLICT REPLACE, value BLOB)")
        wconn.execute(
            "INSERT INTO ItemTable(key, value) VALUES(?, ?)",
            ("composer.composerData", _compact({"allComposers": repo_composers[repo.idx]})),
        )
        wconn.commit()
        wconn.close()

    repo_counts = Counter(c.repo_idx for c in composers)
    top_repo_idx = sorted(repo_counts.keys(), key=lambda i: (-repo_counts[i], str(repos[i].path)))[0]
    active_comp = max((c for c in composers if c.repo_idx == top_repo_idx), key=lambda c: c.payload_bytes)
    return CursorCorpusInfo(
        root_dir=out_root,
        user_dir=user_dir,
        global_db=global_db,
        workspaces_dir=ws_dir,
        repos=tuple(repos),
        composers=tuple(composers),
        active_composer=active_comp,
        total_payload_bytes=total_payload,
    )


def append_cursor_bubbles(
    global_db: Path,
    composer_id: str,
    repo: RepoInfo,
    n_bubbles: int,
    start_idx: int,
    seed: int,
    profile_path: str | Path | None = None,
) -> int:
    """Insert `n_bubbles` into an existing composer inside `global_db` for S4 incremental sync."""
    prof = load_calibration_profile(profile_path or DEFAULT_CURSOR_PROFILE)
    rng = random.Random(seed)
    topic = rng.choice(TOPICS)
    focus_files = tuple(repo.files[:4])

    conn = sqlite3.connect(str(global_db), timeout=10.0)
    added_bytes = 0
    try:
        ckey = f"composerData:{composer_id}"
        row = conn.execute("SELECT value FROM cursorDiskKV WHERE key = ?", (ckey,)).fetchone()
        c_obj = json.loads(row[0]) if row else {}
        headers = list(c_obj.get("fullConversationHeadersOnly") or [])
        base_ms = BASE_TS_MS + 9_000_000
        new_rows: list[tuple[str, str]] = []
        for k in range(n_bubbles):
            bid, bkey, bval_obj = _build_bubble(rng, composer_id, start_idx + k, repo, focus_files, topic, prof, base_ms + k * 2000)
            bval_str = _compact(bval_obj)
            new_rows.append((bkey, bval_str))
            headers.append({"bubbleId": bid, "type": bval_obj["type"]})
            added_bytes += len(bval_str.encode("utf-8"))
        c_obj["fullConversationHeadersOnly"] = headers
        c_obj["lastUpdatedAt"] = base_ms + n_bubbles * 2000
        conn.executemany("INSERT OR REPLACE INTO cursorDiskKV(key, value) VALUES(?, ?)", new_rows)
        conn.execute("INSERT OR REPLACE INTO cursorDiskKV(key, value) VALUES(?, ?)", (ckey, _compact(c_obj)))
        conn.commit()
    finally:
        conn.close()
    return added_bytes
