"""Statistically calibrated OpenCode v1 SQLite corpus generator (`DRS-223`)."""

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
from synth.text import TOPICS, build_user_or_assistant_message, make_symbol, make_trace


DEFAULT_OPENCODE_PROFILE = Path(__file__).resolve().parent / "opencode_calibration_profile.json"
BASE_TS_MS = 1_765_600_000_000


@dataclass(frozen=True)
class OpencodeSessionInfo:
    session_id: str
    repo_idx: int
    repo_name: str
    repo_path: Path
    messages: int
    parts: int
    payload_bytes: int


@dataclass(frozen=True)
class OpencodeCorpusInfo:
    root_dir: Path
    db_path: Path
    workspaces_dir: Path
    repos: tuple[RepoInfo, ...]
    sessions: tuple[OpencodeSessionInfo, ...]
    active_session: OpencodeSessionInfo
    total_payload_bytes: int


def _compact(obj: dict[str, Any]) -> str:
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False)


def _create_v1_schema(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE project (id TEXT PRIMARY KEY, worktree TEXT, time_created INTEGER)")
    conn.execute(
        "CREATE TABLE session ("
        "id TEXT PRIMARY KEY, project_id TEXT, parent_id TEXT, slug TEXT, "
        "directory TEXT, title TEXT, version TEXT, time_created INTEGER, time_updated INTEGER)"
    )
    conn.execute(
        "CREATE TABLE message ("
        "id TEXT PRIMARY KEY, session_id TEXT, time_created INTEGER, time_updated INTEGER, data TEXT)"
    )
    conn.execute(
        "CREATE TABLE part ("
        "id TEXT PRIMARY KEY, message_id TEXT, session_id TEXT, "
        "time_created INTEGER, time_updated INTEGER, data TEXT)"
    )
    conn.execute("CREATE INDEX idx_message_session ON message(session_id, time_created)")
    conn.execute("CREATE INDEX idx_part_message ON part(message_id)")
    conn.execute("CREATE INDEX idx_part_session ON part(session_id)")


def _build_message_and_parts(
    rng: random.Random,
    sid: str,
    m_seq: int,
    part_seq_start: int,
    repo: RepoInfo,
    focus_files: tuple[str, ...],
    topic: tuple[str, str, str],
    prof: dict[str, Any],
    ts_ms: int,
) -> tuple[tuple[str, str, int, int, str], list[tuple[str, str, str, int, int, str]], int]:
    mc = prof["message_composition"]
    tools_p = prof["tools"]
    sig_share = float(prof["signals"].get("user_decision_signal_share", 0.35))
    role = "user" if m_seq == 0 else pick_weighted(rng, mc.get("role_shares", {"user": 0.2, "assistant": 0.8}))
    if role not in ("user", "assistant", "system"):
        role = "assistant"
    mid = f"{sid}-m-{m_seq:05d}"
    msg_data = _compact({
        "role": role,
        "path": {"cwd": str(repo.path), "root": str(repo.path)},
        "time": {"created": ts_ms},
    })
    msg_row = (mid, sid, ts_ms, ts_ms, msg_data)
    payload_bytes = len(msg_data.encode("utf-8"))

    part_rows: list[tuple[str, str, str, int, int, str]] = []
    p_cnt = 1 if role == "user" else max(1, min(6, int(round(quant(prof["scale"]["parts_per_message_quantiles"], rng.random(), low=1, power=1.2)))))

    txt_q_map = mc["text_bytes_by_role"].get("user" if role == "user" else "assistant", {"p5": 24, "p50": 240, "p90": 2400, "max": 12000})
    out_q = mc.get("tool_output_bytes", {"p5": 160, "p50": 720, "p90": 2700, "max": 16000})
    tool_shares = tools_p.get("tool_name_shares", {"shell": 0.55, "read": 0.25, "edit": 0.20})
    err_share = float(tools_p.get("tool_error_share", 0.02))
    pt_shares = mc.get("part_type_shares", {"tool": 0.55, "reasoning": 0.35, "text": 0.10})

    for pi in range(p_cnt):
        pid = f"{sid}-p-{part_seq_start + pi:06d}"
        pts = ts_ms + 100 + pi * 50
        if role in ("user", "system") or (pi == 0 and m_seq <= 1):
            ptype = "text"
        else:
            ptype = pick_weighted(rng, pt_shares)
        if ptype == "text":
            with_sig = (role == "user") and (rng.random() < max(0.05, sig_share))
            body = build_user_or_assistant_message(
                rng, "user" if role != "assistant" else "assistant",
                txt_q_map, repo, topic, focus_files,
                with_decision_signal=with_sig, with_decision_lifecycle=with_sig and rng.random() < 0.35,
            )
            # Keep `"type"` as the FIRST key for deja instr(substr(p.data,1,120),'"type":"text"') compatibility
            pdata = _compact({"type": "text", "text": body, "time": {"start": pts}})
        elif ptype == "reasoning":
            sym = make_symbol(rng, repo)
            body = f"Inspecting {repo.mod} state for {sym} before applying {topic[2]}."
            pdata = _compact({"type": "reasoning", "text": body, "time": {"start": pts}})
        else:
            tname = pick_weighted(rng, tool_shares)
            if tname == "other":
                tname = "bash"
            sym = make_symbol(rng, repo)
            rel = rng.choice(focus_files or repo.files)
            full_fp = str(repo.path / rel)
            out_sz = int(max(120, min(12_000, quant(out_q, rng.random(), low=120, power=1.4))))
            is_err = rng.random() < err_share
            if tname in ("shell", "bash", "execute"):
                norm_tool = "bash"
                inp: dict[str, Any] = {"command": f"cargo test -p {repo.mod} -- {sym}"}
                out_str = make_trace(rng, out_sz, repo, focus_files)
            elif tname in ("edit", "write", "patch", "apply_patch"):
                norm_tool = "edit" if tname != "write" else "write"
                inp = {"filePath": full_fp, "newString": f"// updated {sym}"}
                out_str = f"Updated {rel} cleanly."
            else:
                norm_tool = "read"
                inp = {"filePath": full_fp}
                out_str = f"Read {rel} ({out_sz} bytes)."
            pdata = _compact({
                "type": "tool",
                "callID": f"oc-call-{sid}-{part_seq_start + pi}",
                "tool": norm_tool,
                "state": {
                    "status": "error" if is_err else "completed",
                    "input": inp,
                    "output": out_str,
                    "metadata": {"exit": 1 if is_err else 0},
                },
                "time": {"start": pts},
            })
        payload_bytes += len(pdata.encode("utf-8"))
        part_rows.append((pid, mid, sid, pts, pts, pdata))

    return msg_row, part_rows, payload_bytes


def generate_opencode_corpus(
    out_root: Path,
    target_mib: float,
    seed: int,
    profile_path: str | Path | None = None,
) -> OpencodeCorpusInfo:
    prof = load_calibration_profile(profile_path or DEFAULT_OPENCODE_PROFILE)
    rng = random.Random(seed)
    out_root.mkdir(parents=True, exist_ok=True)
    db_path = out_root / "opencode.db"
    for suffix in ("", "-wal", "-shm", "-journal"):
        p = out_root / f"opencode.db{suffix}"
        if p.exists():
            p.unlink()
    ws_dir = out_root / "workspaces"
    if ws_dir.exists():
        shutil.rmtree(ws_dir)
    ws_dir.mkdir(parents=True, exist_ok=True)

    target_bytes = int(target_mib * 1024 * 1024)
    n_repos = max(3, min(32, int(round(max(3.0, target_mib / 4.0)))))
    ext_shares = prof["signals"].get("ext_shares") or {"js": 0.4, "ts": 0.3, "md": 0.2, "py": 0.1}
    repos = build_repo_pool(ws_dir, n_repos, rng, ext_shares)
    repo_weights = [1.0 / ((i + 1.0) ** 1.35) for i in range(len(repos))]
    sess_q = prof["scale"]["session_payload_bytes_quantiles"]
    max_single_sess = max(128 * 1024, int(target_bytes * 0.28))

    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = OFF")
    _create_v1_schema(conn)

    for repo in repos:
        conn.execute("INSERT INTO project(id, worktree, time_created) VALUES(?, ?, ?)", (f"proj-{repo.idx:03d}", str(repo.path), BASE_TS_MS))

    sessions: list[OpencodeSessionInfo] = []
    total_payload = 0
    s_idx = 0
    msg_batch: list[tuple[str, str, int, int, str]] = []
    part_batch: list[tuple[str, str, str, int, int, str]] = []
    sess_batch: list[tuple[str, str, None, str, str, str, str, int, int]] = []

    while total_payload < target_bytes:
        repo = rng.choices(repos, weights=repo_weights, k=1)[0]
        raw_sz = int(quant(sess_q, rng.random(), low=12 * 1024, power=1.7))
        sess_target = min(max_single_sess, max(8 * 1024, raw_sz))
        if total_payload + sess_target > target_bytes and len(sessions) >= 4:
            sess_target = max(8 * 1024, target_bytes - total_payload)

        sid = f"oc-sess-{seed}-{s_idx:04d}"
        focus_files = tuple(rng.sample(repo.files, min(4, len(repo.files))))
        topic = rng.choice(TOPICS)
        sess_bytes = 0
        m_seq = 0
        p_seq = 0
        created_ms = BASE_TS_MS + s_idx * 90_000

        while sess_bytes < sess_target or m_seq < 2:
            m_row, p_rows, mb = _build_message_and_parts(
                rng, sid, m_seq, p_seq, repo, focus_files, topic, prof, created_ms + m_seq * 2_000,
            )
            msg_batch.append(m_row)
            part_batch.extend(p_rows)
            sess_bytes += mb
            m_seq += 1
            p_seq += len(p_rows)
            if m_seq >= 4000:
                break

        sess_batch.append((
            sid,
            f"proj-{repo.idx:03d}",
            None,
            f"slug-{s_idx}",
            str(repo.path),
            f"{topic[0]} {repo.mod}",
            "1.0.0",
            created_ms,
            created_ms + m_seq * 2_000,
        ))
        sessions.append(
            OpencodeSessionInfo(
                session_id=sid,
                repo_idx=repo.idx,
                repo_name=repo.name,
                repo_path=repo.path,
                messages=m_seq,
                parts=p_seq,
                payload_bytes=sess_bytes,
            )
        )
        total_payload += sess_bytes
        s_idx += 1

        if len(part_batch) >= 3000:
            conn.executemany("INSERT INTO session VALUES(?,?,?,?,?,?,?,?,?)", sess_batch)
            conn.executemany("INSERT INTO message VALUES(?,?,?,?,?)", msg_batch)
            conn.executemany("INSERT INTO part VALUES(?,?,?,?,?,?)", part_batch)
            sess_batch.clear(); msg_batch.clear(); part_batch.clear()

    if sess_batch:
        conn.executemany("INSERT INTO session VALUES(?,?,?,?,?,?,?,?,?)", sess_batch)
    if msg_batch:
        conn.executemany("INSERT INTO message VALUES(?,?,?,?,?)", msg_batch)
    if part_batch:
        conn.executemany("INSERT INTO part VALUES(?,?,?,?,?,?)", part_batch)
    conn.commit()
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    conn.close()

    repo_counts = Counter(s.repo_idx for s in sessions)
    top_repo_idx = sorted(repo_counts.keys(), key=lambda i: (-repo_counts[i], str(repos[i].path)))[0]
    active_sess = max((s for s in sessions if s.repo_idx == top_repo_idx), key=lambda s: s.payload_bytes)
    return OpencodeCorpusInfo(
        root_dir=out_root,
        db_path=db_path,
        workspaces_dir=ws_dir,
        repos=tuple(repos),
        sessions=tuple(sessions),
        active_session=active_sess,
        total_payload_bytes=total_payload,
    )


def append_opencode_parts(
    db_path: Path,
    session_id: str,
    repo: RepoInfo,
    n_messages: int,
    start_m_seq: int,
    start_p_seq: int,
    seed: int,
    profile_path: str | Path | None = None,
) -> int:
    """Append `n_messages` + parts to an existing OpenCode v1 session for S4 incremental sync."""
    prof = load_calibration_profile(profile_path or DEFAULT_OPENCODE_PROFILE)
    rng = random.Random(seed)
    topic = rng.choice(TOPICS)
    focus_files = tuple(repo.files[:4])

    conn = sqlite3.connect(str(db_path), timeout=10.0)
    added = 0
    try:
        base_ms = BASE_TS_MS + 9_000_000
        msgs: list[tuple[str, str, int, int, str]] = []
        parts: list[tuple[str, str, str, int, int, str]] = []
        p_cur = start_p_seq
        for k in range(n_messages):
            m_row, p_rows, mb = _build_message_and_parts(
                rng, session_id, start_m_seq + k, p_cur, repo, focus_files, topic, prof, base_ms + k * 2_000,
            )
            msgs.append(m_row)
            parts.extend(p_rows)
            p_cur += len(p_rows)
            added += mb
        conn.executemany("INSERT INTO message VALUES(?,?,?,?,?)", msgs)
        conn.executemany("INSERT INTO part VALUES(?,?,?,?,?,?)", parts)
        conn.execute("UPDATE session SET time_updated = ? WHERE id = ?", (base_ms + n_messages * 2_000, session_id))
        conn.commit()
    finally:
        conn.close()
    return added
