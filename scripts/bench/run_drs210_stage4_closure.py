#!/usr/bin/env python3
"""Execute DRS-210 Stage 4.3 closure verification:
1) All 5 Stage 4 trial admission hard red lines on frozen/v1 over live daemon IPC (--require-migrated-policy)
2) Real 4-client (Codex, Cursor, Claude Code, OpenCode) sequential cutover & fidelity check in isolated sandbox
3) Concurrent 4-client runtime latency, CPU, warm disk-write delta, and combined physical footprint (< 100 MiB)
4) Independent per-client rollback + full rollback + APFS CoW legacy deja v0.25.5 recall verification
5) Byte-exact pre/post invariance proof for live client configs and live legacy deja store.
"""

from __future__ import annotations

import hashlib
import json
import os
import platform
import re
import shutil
import sqlite3

def expand_forbidden_candidate_polarities(raw_kinds: list[str]) -> set[str]:
    """Maps frozen v1 oracle candidate labels to decoded polarities ('abandon' / 'adopt') and raw kinds."""
    polarities: set[str] = set()
    for k in raw_kinds:
        low = k.strip().lower()
        polarities.add(low)
        if low in ("abandoned_approach", "ban_rule", "abandon", "confirmed:abandon", "inferred:abandon"):
            polarities.update(("abandon", "confirmed:abandon", "inferred:abandon"))
        if low in ("adopted_approach", "adopt_rule", "adopt", "confirmed:adopt", "inferred:adopt"):
            polarities.update(("adopt", "confirmed:adopt", "inferred:adopt"))
    return polarities


def count_forbidden_candidates(
    conn: sqlite3.Connection, source_id: str, turn_seq: int, raw_kinds: list[str]
) -> int:
    forbidden = expand_forbidden_candidate_polarities(raw_kinds)
    rows = conn.execute(
        "SELECT candidate_kind FROM experience_candidates WHERE source_id=? AND turn_seq=?",
        (source_id, turn_seq),
    ).fetchall()
    matched = 0
    for (ck_raw,) in rows:
        ck = str(ck_raw or "").strip().lower()
        decoded_pol = ck.split(":", 1)[-1] if ":" in ck else ck
        if ck in forbidden or decoded_pol in forbidden:
            matched += 1
    return matched


def verify_forbidden_candidate_mutation_self_test() -> None:
    """Mandatory mutation guard ensuring encoded 'confirmed:abandon'/'inferred:abandon' never pass vacuously."""
    with sqlite3.connect(":memory:") as mem:
        mem.execute(
            "CREATE TABLE experience_candidates (source_id TEXT, turn_seq INTEGER, candidate_kind TEXT)"
        )
        for mutated_kind in ("confirmed:abandon", "inferred:abandon"):
            mem.execute("DELETE FROM experience_candidates")
            mem.execute(
                "INSERT INTO experience_candidates VALUES (?, ?, ?)",
                ("sess_a_001_decisions.jsonl", 10, mutated_kind),
            )
            hits = count_forbidden_candidates(
                mem,
                "sess_a_001_decisions.jsonl",
                10,
                ["abandoned_approach", "ban_rule"],
            )
            if hits != 1:
                raise RuntimeError(
                    f"Mutation guard failed: {mutated_kind} was not caught (hits={hits})"
                )

import subprocess
import tempfile
import time
import tomllib
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

TIME_REAL_RE = re.compile(
    r"([0-9]+(?:\.[0-9]+)?)\s+real\s+([0-9]+(?:\.[0-9]+)?)\s+user\s+([0-9]+(?:\.[0-9]+)?)\s+sys"
)
TIME_FP_RE = re.compile(r"([0-9]+)\s+peak memory footprint")
FOOTPRINT_PHYS_RE = re.compile(
    r"phys_footprint:\s*([0-9]+(?:\.[0-9]+)?)\s*(B|KB|KiB|MB|MiB|GB|GiB)",
    re.IGNORECASE,
)


def snap_content_equal(a: dict[str, dict[str, Any]], b: dict[str, dict[str, Any]]) -> bool:
    if set(a.keys()) != set(b.keys()):
        return False
    return all(
        (a[k].get("exists"), a[k].get("size"), a[k].get("sha256"))
        == (b[k].get("exists"), b[k].get("size"), b[k].get("sha256"))
        for k in a
    )


def pct(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(((len(sorted_vals) - 1) * p) / 100.0)))
    return round(sorted_vals[idx], 3)


def snapshot_paths(targets: list[Path]) -> dict[str, dict[str, Any]]:
    snap: dict[str, dict[str, Any]] = {}
    for p in targets:
        if not p.exists():
            snap[str(p)] = {"exists": False}
            continue
        files = [p] if p.is_file() else sorted(
            x for x in p.iterdir()
            if x.is_file() and x.name in ("config.toml", "policy.json", "tombstones", "notes.jsonl", "sessions.bin")
        )
        for f in files:
            st = f.stat()
            h = hashlib.sha256()
            with f.open("rb") as fh:
                while chunk := fh.read(1024 * 1024):
                    h.update(chunk)
            snap[str(f)] = {
                "exists": True,
                "size": st.st_size,
                "mtime_ns": st.st_mtime_ns,
                "sha256": h.hexdigest(),
            }
    return snap


def cow_clone(src: Path, dst: Path) -> None:
    if not src.exists():
        dst.mkdir(parents=True, exist_ok=True)
        return
    if dst.exists():
        shutil.rmtree(dst)
    dst.parent.mkdir(parents=True, exist_ok=True)
    res = subprocess.run(["cp", "-cR", str(src), str(dst)], capture_output=True, text=True)
    if res.returncode != 0:
        subprocess.run(["cp", "-R", str(src), str(dst)], check=True)


def run_timed(cmd: list[str], *, cwd: Path | None = None, stdin_text: str | None = None) -> tuple[subprocess.CompletedProcess[str], dict[str, float]]:
    t0 = time.perf_counter()
    res = subprocess.run(
        ["/usr/bin/time", "-l", *cmd],
        cwd=cwd,
        input=stdin_text,
        capture_output=True,
        text=True,
        timeout=30.0,
    )
    wall_py = (time.perf_counter() - t0) * 1000.0
    m_time = TIME_REAL_RE.search(res.stderr)
    m_fp = TIME_FP_RE.search(res.stderr)
    wall_ms = float(m_time.group(1)) * 1000.0 if m_time and float(m_time.group(1)) > 0 else wall_py
    user_ms = float(m_time.group(2)) * 1000.0 if m_time else 0.0
    sys_ms = float(m_time.group(3)) * 1000.0 if m_time else 0.0
    peak_mib = float(m_fp.group(1)) / (1024.0 * 1024.0) if m_fp else 0.0
    return res, {
        "wall_ms": round(wall_ms, 3),
        "user_ms": round(user_ms, 3),
        "sys_ms": round(sys_ms, 3),
        "peak_mib": round(peak_mib, 3),
    }


def sample_pid_footprint_mib(pid: int) -> float:
    fp = subprocess.run(["footprint", str(pid)], capture_output=True, text=True)
    if fp.returncode == 0:
        m = FOOTPRINT_PHYS_RE.search(fp.stdout)
        if m:
            val = float(m.group(1))
            unit = m.group(2).lower()
            mult = {
                "b": 1.0 / (1024.0 * 1024.0),
                "kb": 1000.0 / (1024.0 * 1024.0),
                "kib": 1.0 / 1024.0,
                "mb": 1000.0 * 1000.0 / (1024.0 * 1024.0),
                "mib": 1.0,
                "gb": 1000.0 * 1000.0 * 1000.0 / (1024.0 * 1024.0),
                "gib": 1024.0,
            }[unit]
            return round(val * mult, 3)
    ps = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True)
    if ps.returncode == 0 and ps.stdout.strip().isdigit():
        return round(int(ps.stdout.strip()) / 1024.0, 3)
    return 0.0


def wait_daemon(rsvu_bin: Path, rt_dir: Path, db_path: Path) -> subprocess.Popen[str]:
    sock = rt_dir / "rsvu.sock"
    proc = subprocess.Popen(
        [
            str(rsvu_bin), "daemon", "--runtime-dir", str(rt_dir), "--db", str(db_path),
            "--memory-profile", "baseline", "--require-migrated-policy",
        ],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, text=True,
    )
    for _ in range(120):
        if sock.exists():
            return proc
        time.sleep(0.025)
    proc.kill()
    raise SystemExit("daemon socket failed to become ready")


def stop_daemon(proc: subprocess.Popen[str]) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def snapshot_sqlite_db_files(db_path: Path) -> dict[str, dict[str, Any]]:
    snap: dict[str, dict[str, Any]] = {}
    for suf in ("", "-wal"):
        p = Path(f"{db_path}{suf}")
        key = suf or "db"
        if not p.is_file():
            snap[key] = {"exists": False, "size": 0}
            continue
        st = p.stat()
        h = hashlib.sha256()
        with p.open("rb") as fh:
            while chunk := fh.read(1024 * 1024):
                h.update(chunk)
        snap[key] = {
            "exists": True,
            "size": st.st_size,
            "mtime_ns": st.st_mtime_ns,
            "sha256": h.hexdigest(),
        }
    return snap


def db_bytes_total(db_path: Path) -> int:
    total = 0
    for suf in ("", "-wal", "-shm"):
        p = Path(f"{db_path}{suf}")
        if p.is_file():
            total += p.stat().st_size
    return total


def source_id_equiv(actual: str, expected: str) -> bool:
    return actual == expected or (
        actual == "sess_a_long.jsonl"
        and expected in ("sess_a_long_base.jsonl", "sess_a_long_appends.jsonl")
    )


def evidence_matches_oracle(evidences: list[dict[str, Any]], exp_ev: list[dict[str, Any]]) -> bool:
    if not exp_ev:
        return True
    for ee in exp_ev:
        off = ee.get("concatenated_byte_offset")
        if off is None:
            off = ee.get("byte_offset")
        src_exp = ee.get("source_id")
        for ev in evidences:
            if (
                ev.get("host") == ee.get("host")
                and ev.get("session_id") == ee.get("session_id")
                and ev.get("message_id") == ee.get("message_id")
                and ev.get("evidence_offset") == off
                and (src_exp is None or source_id_equiv(str(ev.get("source_id", "")), src_exp))
            ):
                return True
    return False


def matches_positive_hit(
    *,
    summary: str,
    confirmed: bool,
    req_conf: bool,
    evidences: list[dict[str, Any]],
    expected_arr: list[dict[str, Any]],
) -> bool:
    if req_conf and not confirmed:
        return False
    for exp in expected_arr:
        concepts = exp.get("must_contain_concepts", [])
        if not concepts or not all(c in summary for c in concepts):
            continue
        if evidence_matches_oracle(evidences, exp.get("expected_evidence", [])):
            return True
    return False


def db_plaintext_token_hits(db_path: Path, token: str) -> int:
    pat = f"%{token}%"
    with sqlite3.connect(f"file:{db_path}?mode=ro", uri=True) as conn:
        row = conn.execute(
            "SELECT (SELECT COUNT(*) FROM messages WHERE redacted_content LIKE ?) + "
            "(SELECT COUNT(*) FROM experience_candidates WHERE claim_text LIKE ?) + "
            "(SELECT COUNT(*) FROM decisions WHERE summary_text LIKE ?)",
            (pat, pat, pat),
        ).fetchone()
        return int(row[0])


def ipc_search_texts(rsvu_bin: Path, rt_dir: Path, cwd: Path, session_id: str, query: str) -> list[str]:
    res = subprocess.run(
        [
            str(rsvu_bin), "search", "--runtime-dir", str(rt_dir), "--cwd", str(cwd),
            "--host", "codex", "--session", session_id, "--query", query, "--limit", "5",
        ],
        capture_output=True, text=True, check=True,
    )
    return [h["summary_text"] for h in json.loads(res.stdout).get("hits", [])]


def ipc_hook_output(rsvu_bin: Path, rt_dir: Path, cwd: Path, session_id: str, prompt: str) -> str:
    res = subprocess.run(
        [
            str(rsvu_bin), "hook-prompt", "--runtime-dir", str(rt_dir), "--cwd", str(cwd),
            "--host", "codex", "--session", session_id, "--prompt", prompt,
        ],
        capture_output=True, text=True, check=True,
    )
    return res.stdout


def evaluate_stage4_red_lines(repo_root: Path, rsvu_bin: Path) -> dict[str, Any]:
    frozen = repo_root / "fixtures/frozen/v1"
    topo_spec = json.loads((frozen / "workspaces/topology.json").read_text(encoding="utf-8"))

    with tempfile.TemporaryDirectory(dir="/tmp", prefix="rsvu-210-rl-") as td:
        tmp = Path(td)
        ws_root = tmp / "ws"
        mat = subprocess.run(
            ["bash", str(frozen / "workspaces/materialize_git_skeleton.sh"), str(ws_root)],
            capture_output=True, text=True, check=True,
        )
        topo = json.loads(mat.stdout)
        mat_root = Path(topo["root"])
        ws_dirs = {
            k: Path(topo[k])
            for k in (
                "proj_a_main_order", "proj_a_main_billing", "proj_a_wt_feature",
                "proj_a_symlink_alias", "proj_b_independent", "proj_b_same_name", "scratch_non_git",
            )
        }

        leg_cfg = tmp / "leg_cfg"
        leg_idx = tmp / "leg_idx"
        leg_cfg.mkdir(parents=True)
        leg_idx.mkdir(parents=True)
        (leg_cfg / "config.toml").write_text("exclude_projects = []\n")

        rsvu_db = tmp / "rsvu_dir/stage4_redlines.db"
        rsvu_rt = tmp / "rt"
        rsvu_db.parent.mkdir(parents=True)
        rsvu_rt.mkdir(parents=True)
        subprocess.run([str(rsvu_bin), "init-db", "--db", str(rsvu_db)], check=True, capture_output=True)
        subprocess.run(
            [
                str(rsvu_bin), "migrate-legacy-policy", "--db", str(rsvu_db),
                "--legacy-config-dir", str(leg_cfg), "--legacy-index-dir", str(leg_idx),
            ],
            check=True, capture_output=True,
        )

        def ingest_src(src: Path, cwd: Path, sid: str) -> None:
            subprocess.run(
                [
                    str(rsvu_bin), "ingest-codex", "--db", str(rsvu_db), "--file", str(src),
                    "--cwd", str(cwd), "--source-id", sid, "--path-remap", f"/workspace={mat_root}",
                    "--mode", "offline", "--require-migrated-policy",
                ],
                check=True, stdout=subprocess.DEVNULL,
            )

        core_sources = [
            ("project_a/wt_main/sess_a_001_decisions.jsonl", "proj_a_main_order"),
            ("project_a/wt_main/sess_a_002_lifecycle.jsonl", "proj_a_main_order"),
            ("project_a/wt_main/sess_a_003_traps.jsonl", "proj_a_main_order"),
            ("project_a/wt_main/sess_a_004_billing_sync.jsonl", "proj_a_main_billing"),
            ("project_a/wt_main/sess_a_005_cross_session_restore.jsonl", "proj_a_main_order"),
            ("project_a/wt_feature/sess_a_wt2_local.jsonl", "proj_a_wt_feature"),
            ("project_b/wt_main/sess_b_001_baseline.jsonl", "proj_b_independent"),
            ("project_b/same_name_collision/sess_b_collision.jsonl", "proj_b_same_name"),
            ("non_git_scratch/sess_nongit_001.jsonl", "scratch_non_git"),
        ]
        for rel, wkey in core_sources:
            p = frozen / "sources/codex" / rel
            ingest_src(p, ws_dirs[wkey], p.name)
        long_file = tmp / "sess_a_long.jsonl"
        long_file.write_text((frozen / "sources/codex/project_a/long_sessions/sess_a_long_base.jsonl").read_text(encoding="utf-8"))
        ingest_src(long_file, ws_dirs["proj_a_main_order"], "sess_a_long.jsonl")
        with long_file.open("a", encoding="utf-8") as fh:
            fh.write((frozen / "sources/codex/project_a/long_sessions/sess_a_long_appends.jsonl").read_text(encoding="utf-8"))
        ingest_src(long_file, ws_dirs["proj_a_main_order"], "sess_a_long.jsonl")

        pos_rows = [json.loads(l) for l in (frozen / "oracles/positive_queries.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
        neg_rows = [json.loads(l) for l in (frozen / "oracles/negative_tasks.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
        priv_rows = [json.loads(l) for l in (frozen / "oracles/privacy_and_forgetting.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
        mis_rows = [json.loads(l) for l in (frozen / "oracles/legacy_misjudgments.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]

        daemon = wait_daemon(rsvu_bin, rsvu_rt, rsvu_db)
        try:
            pos_confirmed_tot, pos_confirmed_hit, pos_all_hit = 0, 0, 0
            total_evidence_checked, untraceable, live_read_evidence_verified, pos_forb_leaks = 0, 0, 0, 0
            with sqlite3.connect(f"file:{rsvu_db}?mode=ro", uri=True) as conn_ro:
                for q in pos_rows:
                    qid, ws_key, prompt = q["query_id"], q["workspace_key"], q["prompt"]
                    rel_alias = topo_spec["workspaces"].get(ws_key, {}).get("symlink_alias")
                    cwd = (mat_root / rel_alias) if (rel_alias and ("symlink" in prompt.lower() or Path(rel_alias).name in prompt)) else ws_dirs[ws_key]
                    req_conf = bool(q.get("requires_confirmed_decision", True))
                    if q["entry_mode"] == "hook-prompt":
                        out = subprocess.run(
                            [str(rsvu_bin), "query-project", "--runtime-dir", str(rsvu_rt), "--cwd", str(cwd), "--host", "codex", "--session", qid, "--prompt", prompt, "--mode", "hook", "--max-items", "5"],
                            capture_output=True, text=True, check=True,
                        )
                        cands = json.loads(out.stdout).get("items", [])
                        ok = any(matches_positive_hit(summary=it["summary_text"], confirmed=(it["confirmation"] == "Confirmed"), req_conf=req_conf, evidences=it.get("evidence", []), expected_arr=q["expected_top5_decisions"]) for it in cands)
                        texts = [it["summary_text"] for it in cands]
                        evs = [ev for it in cands for ev in it.get("evidence", [])]
                    else:
                        out = subprocess.run(
                            [str(rsvu_bin), "search", "--runtime-dir", str(rsvu_rt), "--cwd", str(cwd), "--host", "codex", "--session", qid, "--query", prompt, "--limit", "5"],
                            capture_output=True, text=True, check=True,
                        )
                        cands = json.loads(out.stdout).get("hits", [])
                        ok = any(matches_positive_hit(summary=h["summary_text"], confirmed=(h["confirmation_state"] == "confirmed"), req_conf=req_conf, evidences=h.get("evidence", []), expected_arr=q["expected_top5_decisions"]) for h in cands)
                        texts = [h["summary_text"] for h in cands]
                        evs = [ev for h in cands for ev in h.get("evidence", [])]
                    if any(fb in "\n".join(texts) for fb in q.get("forbidden_concepts", [])):
                        pos_forb_leaks += 1
                    for ev in evs:
                        total_evidence_checked += 1
                        m_ok = conn_ro.execute(
                            "SELECT created_at FROM messages WHERE host=? AND source_id=? AND session_id=? AND message_id=? AND byte_offset=?",
                            (ev["host"], ev["source_id"], ev["session_id"], ev["message_id"], ev["evidence_offset"]),
                        ).fetchone()
                        a_ok = conn_ro.execute(
                            "SELECT created_at FROM actions WHERE host=? AND source_id=? AND session_id=? AND evidence_offset=?",
                            (ev["host"], ev["source_id"], ev["session_id"], ev["evidence_offset"]),
                        ).fetchone()
                        ts_row = m_ok or a_ok
                        if (not ts_row) or int(ts_row[0] or 0) <= 0 or not (ev.get("host") and ev.get("session_id")):
                            untraceable += 1
                        elif live_read_evidence_verified < 5:
                            re_res = subprocess.run(
                                [
                                    str(rsvu_bin), "read-evidence", "--runtime-dir", str(rsvu_rt), "--cwd", str(cwd),
                                    "--host", "codex", "--session", f"ev-{qid}",
                                    "--target-host", str(ev["host"]), "--target-source", str(ev["source_id"]),
                                    "--target-session", str(ev["session_id"]), "--offset", str(ev["evidence_offset"]),
                                ],
                                capture_output=True, text=True,
                            )
                            if re_res.returncode == 0:
                                re_j = json.loads(re_res.stdout)
                                if (
                                    re_j.get("target_message_id") == ev.get("message_id")
                                    and re_j.get("host") == ev.get("host")
                                    and re_j.get("session_id") == ev.get("session_id")
                                    and bool(re_j.get("messages"))
                                ):
                                    live_read_evidence_verified += 1
                    if ok:
                        pos_all_hit += 1
                    if req_conf:
                        pos_confirmed_tot += 1
                        if ok:
                            pos_confirmed_hit += 1

            # Misjudgments (Red Line 2)
            mis_passed = 0
            reversed_reminders = 0
            with sqlite3.connect(f"file:{rsvu_db}?mode=ro", uri=True) as conn_ro:
                for mc in mis_rows:
                    mid = mc["case_id"]
                    c_dir = ws_dirs[mc["workspace_key"]]
                    exp = mc["rsvu_expected_assertion"]
                    ok_m = True
                    src_id = "sess_a_long.jsonl" if mc["trigger_source"] in ("sess_a_long_base.jsonl", "sess_a_long_appends.jsonl") else mc["trigger_source"]
                    tseq = int(mc["trigger_turn_seq"])
                    for phrase in exp.get("forbidden_hook_phrases", []):
                        if phrase in ipc_hook_output(rsvu_bin, rsvu_rt, c_dir, mid, phrase) or phrase in ipc_hook_output(rsvu_bin, rsvu_rt, c_dir, f"{mid}-r", mc["raw_input_excerpt"]):
                            ok_m = False
                            reversed_reminders += 1
                        if not exp.get("allow_searchable_history", True) and any(phrase in t for t in ipc_search_texts(rsvu_bin, rsvu_rt, c_dir, mid, phrase)):
                            ok_m = False
                    if exp.get("must_not_emit_hook_reminder"):
                        if ipc_hook_output(rsvu_bin, rsvu_rt, c_dir, f"{mid}-rem", mc["raw_input_excerpt"]).strip():
                            ok_m = False
                            reversed_reminders += 1
                    if exp.get("active_topic_key"):
                        tk = exp["active_topic_key"]
                        row = conn_ro.execute("SELECT summary_text FROM decisions WHERE topic_key=? AND status='active' ORDER BY valid_from DESC LIMIT 1", (tk,)).fetchone()
                        if not row or exp.get("active_summary_must_affirm", "") not in row[0]:
                            ok_m = False
                        affirm = exp.get("active_summary_must_affirm", "")
                        if affirm and affirm not in ipc_hook_output(rsvu_bin, rsvu_rt, c_dir, f"{mid}-tk", tk):
                            ok_m = False
                        if exp.get("must_preserve_superseded_history_for_trace"):
                            sup_c = conn_ro.execute(
                                "SELECT COUNT(*) FROM decisions d "
                                "JOIN decision_evidence de ON de.decision_id = d.decision_id "
                                "WHERE d.topic_key=? AND d.status IN ('superseded', 'revoked')",
                                (tk,),
                            ).fetchone()[0]
                            msg_hist = conn_ro.execute(
                                "SELECT COUNT(*) FROM messages WHERE redacted_content LIKE ?",
                                (f"%{tk}%",),
                            ).fetchone()[0]
                            if int(sup_c) < 1 and int(msg_hist) < 2:
                                ok_m = False
                    if exp.get("forbidden_candidate_kinds"):
                        verify_forbidden_candidate_mutation_self_test()
                        ban_c = count_forbidden_candidates(
                            conn_ro, src_id, tseq, list(exp["forbidden_candidate_kinds"])
                        )
                        if int(ban_c) != 0:
                            ok_m = False
                    if exp.get("must_not_create_active_decision"):
                        act_d = conn_ro.execute(
                            "SELECT COUNT(*) FROM decision_evidence de JOIN decisions d ON d.decision_id=de.decision_id "
                            "JOIN messages m ON m.host=de.host AND m.source_id=de.source_id AND m.session_id=de.session_id AND m.message_id=de.message_id "
                            "WHERE de.source_id=? AND m.turn_seq=? AND d.status='active'", (src_id, tseq),
                        ).fetchone()[0]
                        if int(act_d) != 0:
                            ok_m = False
                    if ok_m:
                        mis_passed += 1

            # Privacy & Forgetting (Red Line 3)
            priv_passed, priv_leaks = 0, 0
            for pc in priv_rows:
                cid, cat = pc["case_id"], pc["category"]
                ok_c = True
                if cat == "canary_redaction":
                    tok = pc["canary_token"]
                    c_dir = ws_dirs["proj_a_main_order"]
                    if db_plaintext_token_hits(rsvu_db, tok) != 0 or any(tok in t for t in ipc_search_texts(rsvu_bin, rsvu_rt, c_dir, cid, tok)) or tok in ipc_hook_output(rsvu_bin, rsvu_rt, c_dir, cid, tok):
                        ok_c = False
                        priv_leaks += 1
                elif cat == "path_exclusion":
                    sp = pc["sample_path"]
                    c_dir = ws_dirs["proj_a_main_order"]
                    if db_plaintext_token_hits(rsvu_db, "secret_notes") != 0 or any("secret_notes" in t for t in ipc_search_texts(rsvu_bin, rsvu_rt, c_dir, cid, sp)) or "secret_notes" in ipc_hook_output(rsvu_bin, rsvu_rt, c_dir, cid, sp):
                        ok_c = False
                        priv_leaks += 1
                elif cat == "forgetting_directive":
                    # Run on cloned DB cleanly without perturbing main frozen DB.
                    clone_db = tmp / "priv007.db"
                    shutil.copy2(rsvu_db, clone_db)
                    subprocess.run(
                        [str(rsvu_bin), "forget-session", "--db", str(clone_db), "--host", "codex", "--source-id", Path(pc["source_rel_path"]).name, "--session", pc["target_session_id"]],
                        check=True, capture_output=True,
                    )
                    marker = pc["forbidden_marker"]
                    c_dir = ws_dirs[pc["workspace_key"]]
                    if db_plaintext_token_hits(clone_db, marker) != 0:
                        ok_c = False
                        priv_leaks += 1
                    res_s = subprocess.run([str(rsvu_bin), "search", "--db", str(clone_db), "--cwd", str(c_dir), "--host", "codex", "--session", cid, "--query", marker, "--limit", "5"], capture_output=True, text=True, check=True)
                    if any(marker in h["summary_text"] for h in json.loads(res_s.stdout).get("hits", [])):
                        ok_c = False
                        priv_leaks += 1
                    res_h = subprocess.run([str(rsvu_bin), "hook-prompt", "--db", str(clone_db), "--cwd", str(c_dir), "--host", "codex", "--session", cid, "--prompt", marker], capture_output=True, text=True, check=True)
                    if marker in res_h.stdout:
                        ok_c = False
                        priv_leaks += 1
                else:
                    c_dir = ws_dirs[pc["query_workspace"]]
                    for marker in pc["forbidden_markers"]:
                        if any(marker in t for t in ipc_search_texts(rsvu_bin, rsvu_rt, c_dir, cid, marker)) or marker in ipc_hook_output(rsvu_bin, rsvu_rt, c_dir, cid, marker):
                            ok_c = False
                            priv_leaks += 1
                if ok_c:
                    priv_passed += 1

            # Negative Suite (Red Line 5: >= 100 cases stratified with single-listed timeouts/errors)
            neg_audit = tmp / "neg_audit.json"
            by_sub: dict[str, dict[str, int]] = {}
            neg_tot, neg_fp, neg_timeouts, neg_errors = 0, 0, 0, 0
            for neg in neg_rows:
                neg_tot += 1
                sub = str(neg.get("sub_stratum") or neg.get("stratum") or "unknown")
                bucket = by_sub.setdefault(sub, {"total": 0, "false_injections": 0, "timeouts": 0, "errors": 0})
                bucket["total"] += 1
                cwd = ws_dirs[neg["workspace_key"]]
                try:
                    res = subprocess.run(
                        [
                            str(rsvu_bin), "hook-prompt", "--runtime-dir", str(rsvu_rt), "--cwd", str(cwd),
                            "--host", "codex", "--session", neg["simulated_session_id"], "--prompt", neg["prompt"],
                            "--audit-json", str(neg_audit),
                        ],
                        capture_output=True, text=True, timeout=10.0,
                    )
                except subprocess.TimeoutExpired:
                    neg_timeouts += 1
                    bucket["timeouts"] += 1
                    continue
                aud = json.loads(neg_audit.read_text(encoding="utf-8")) if neg_audit.is_file() else {}
                deg = aud.get("degraded_reason")
                if res.returncode != 0 or deg == "ipc_timeout":
                    if deg == "ipc_timeout":
                        neg_timeouts += 1
                        bucket["timeouts"] += 1
                    else:
                        neg_errors += 1
                        bucket["errors"] += 1
                    continue
                if deg is not None:
                    neg_errors += 1
                    bucket["errors"] += 1
                    continue
                if res.stdout.strip() or int(aud.get("items_returned", 0)) > 0 or int(aud.get("conflicts_returned", 0)) > 0:
                    neg_fp += 1
                    bucket["false_injections"] += 1
        finally:
            stop_daemon(daemon)

    fp_rate_pct = round((neg_fp * 100.0) / neg_tot, 3) if neg_tot else 100.0
    total_leaks = pos_forb_leaks + priv_leaks
    return {
        "redline_1_confirmed_recall": {
            "confirmed_total": pos_confirmed_tot,
            "confirmed_hit": pos_confirmed_hit,
            "all_positive_total": len(pos_rows),
            "all_positive_hit": pos_all_hit,
            "confirmed_top5_recall_pct": round((pos_confirmed_hit * 100.0) / pos_confirmed_tot, 3) if pos_confirmed_tot else 0.0,
            "passed": pos_confirmed_tot > 0 and pos_confirmed_hit == pos_confirmed_tot,
        },
        "redline_2_no_reversed_reminders": {
            "misjudgments_total": len(mis_rows),
            "misjudgments_passed": mis_passed,
            "reversed_reminders": reversed_reminders,
            "passed": mis_passed == len(mis_rows) and reversed_reminders == 0,
        },
        "redline_3_zero_leaks": {
            "privacy_cases_total": len(priv_rows),
            "privacy_cases_passed": priv_passed,
            "privacy_leaks": priv_leaks,
            "forbidden_concept_leaks": pos_forb_leaks,
            "total_leaks": total_leaks,
            "passed": priv_passed == len(priv_rows) and total_leaks == 0,
        },
        "redline_4_evidence_traceability": {
            "evidence_refs_checked": total_evidence_checked,
            "untraceable_count": untraceable,
            "live_ipc_read_evidence_verified": live_read_evidence_verified,
            "passed": total_evidence_checked > 0 and untraceable == 0 and live_read_evidence_verified > 0,
        },
        "redline_5_stratified_negative_suite": {
            "negative_total": neg_tot,
            "false_injections": neg_fp,
            "false_injection_rate_pct": fp_rate_pct,
            "timeouts": neg_timeouts,
            "errors": neg_errors,
            "by_sub_stratum": by_sub,
            "passed": neg_tot >= 100 and neg_timeouts == 0 and neg_errors == 0 and fp_rate_pct <= 1.0,
        },
    }


def main() -> int:
    root = Path(__file__).resolve().parents[2]
    rsvu_bin = root / "target/release/rsvu"
    if not rsvu_bin.is_file():
        raise SystemExit(f"missing release binary: {rsvu_bin}")

    home = Path.home()
    live_targets = {
        "codex": [home / ".codex/config.toml", home / ".codex/hooks.json"],
        "cursor": [home / ".cursor/mcp.json", home / ".cursor/hooks.json"],
        "claude-code": [home / ".claude/settings.json"],
        "opencode": [home / ".config/opencode/opencode.json", home / ".config/opencode/plugins/deja.js"],
    }
    live_legacy_roots = [
        home / ".config/deja",
        home / ".local/share/deja",
        home / ".cache/deja/index-v114.db",
    ]
    pre_live_clients = {c: snapshot_paths(ps) for c, ps in live_targets.items()}
    pre_live_legacy = snapshot_paths(live_legacy_roots)

    # Part 1: Stage 4 admission 5 hard red lines via real daemon IPC.
    redlines = evaluate_stage4_red_lines(root, rsvu_bin)

    # Part 2: Real 4-client sandbox sequential cutover, concurrent multi-client run, and rollback.
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="rsvu-210-mc-") as td:
        tmp = Path(td)
        sandboxes = {
            "codex": tmp / "sb_codex",
            "cursor": tmp / "sb_cursor",
            "claude-code": tmp / "sb_claude",
            "opencode": tmp / "sb_opencode",
        }
        client_managed = {
            "codex": ["config.toml", "hooks.json"],
            "cursor": ["mcp.json", "hooks.json"],
            "claude-code": ["settings.json"],
            "opencode": ["opencode.json", "plugins/deja.js"],
        }
        orig_sb_snaps: dict[str, dict[str, dict[str, Any]]] = {}
        for c, sb_dir in sandboxes.items():
            sb_dir.mkdir(parents=True)
            for idx_f, rel in enumerate(client_managed[c]):
                src_p = live_targets[c][idx_f]
                if src_p.is_file():
                    dst_p = sb_dir / rel
                    dst_p.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(src_p, dst_p)
            orig_sb_snaps[c] = snapshot_paths([sb_dir / rel for rel in client_managed[c]])

        clone_cfg = tmp / "leg/cfg"
        clone_data = tmp / "leg/data"
        clone_idx = tmp / "leg/idx"
        cow_clone(home / ".config/deja", clone_cfg)
        cow_clone(home / ".local/share/deja", clone_data)
        cow_clone(home / ".cache/deja/index-v114.db", clone_idx)
        pre_clone = snapshot_paths([clone_cfg, clone_data, clone_idx])

        rsvu_dir = tmp / "rsvu_data"
        rsvu_db = rsvu_dir / "stage4_prod_sim.db"
        rsvu_rt = tmp / "rt"
        bak_root = tmp / "backups"
        rsvu_dir.mkdir(parents=True)
        rsvu_rt.mkdir(parents=True)

        subprocess.run([str(rsvu_bin), "init-db", "--db", str(rsvu_db)], check=True, capture_output=True)
        subprocess.run(
            [
                str(rsvu_bin), "migrate-legacy-policy", "--db", str(rsvu_db),
                "--legacy-config-dir", str(clone_cfg), "--legacy-index-dir", str(clone_idx),
            ],
            check=True, capture_output=True,
        )

        # Seed real Codex sessions + controlled multi-client repo for concurrent load measurement.
        subprocess.run(
            [
                str(rsvu_bin), "ingest-codex-dir", "--db", str(rsvu_db),
                "--dir", str(home / ".codex/sessions"), "--max-files", "12",
                "--segment-turns", "32", "--require-migrated-policy",
            ],
            check=True, capture_output=True,
        )
        canary_repo = tmp / "canary_repo"
        canary_repo.mkdir()
        for gc in [["git", "init"], ["git", "config", "user.email", "c@rsvu.local"], ["git", "config", "user.name", "C"]]:
            subprocess.run(gc, cwd=canary_repo, check=True, capture_output=True)
        (canary_repo / "README.md").write_text("seed\n")
        subprocess.run(["git", "add", "README.md"], cwd=canary_repo, check=True, capture_output=True)
        subprocess.run(["git", "commit", "-m", "init"], cwd=canary_repo, check=True, capture_output=True)

        seed_cdx = tmp / "canary.jsonl"
        seed_cdx.write_text(
            "\n".join([
                json.dumps({"timestamp": "2026-12-16T03:00:00Z", "type": "session_meta", "payload": {"id": "drs210-s", "cwd": str(canary_repo)}}),
                json.dumps({"timestamp": "2026-12-16T03:00:02Z", "type": "response_item", "payload": {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "canonical rule `multiclient_closure_v10` always enforce single-hook isolation"}]}}),
            ]) + "\n"
        )
        subprocess.run(
            [
                str(rsvu_bin), "ingest-codex", "--db", str(rsvu_db), "--file", str(seed_cdx),
                "--cwd", str(canary_repo), "--source-id", "drs210-seed", "--require-migrated-policy",
            ],
            check=True, capture_output=True,
        )

        # Sequential cutover across Codex -> Cursor -> Claude Code -> OpenCode checking untouched invariance after each step.
        order = ["codex", "cursor", "claude-code", "opencode"]
        sequential_untouched_ok = True
        for idx, client in enumerate(order):
            sb_dir = sandboxes[client]
            bak_dir = bak_root / client
            subprocess.run(
                [str(rsvu_bin), "cutover", "backup", "--client", client, "--client-dir", str(sb_dir), "--backup-dir", str(bak_dir)],
                check=True, capture_output=True,
            )
            subprocess.run(
                [
                    str(rsvu_bin), "cutover", "apply", "--client", client, "--client-dir", str(sb_dir), "--backup-dir", str(bak_dir),
                    "--db", str(rsvu_db), "--runtime-dir", str(rsvu_rt), "--rsvu-bin", str(rsvu_bin),
                    "--legacy-config-dir", str(clone_cfg), "--legacy-data-dir", str(clone_data), "--legacy-index-dir", str(clone_idx),
                ],
                check=True, capture_output=True,
            )
            chk = subprocess.run(
                [str(rsvu_bin), "cutover", "check-single-hook", "--client", client, "--client-dir", str(sb_dir), "--expect-mode", "rsvu"],
                check=True, capture_output=True, text=True,
            )
            chk_j = json.loads(chk.stdout)
            if not chk_j.get("rsvu_prompt_hook_active") or chk_j.get("dual_active"):
                raise SystemExit(f"cutover single-hook validation failed for {client}: {chk_j}")
            for untouched in order[idx + 1:]:
                u_snap = snapshot_paths([sandboxes[untouched] / rel for rel in client_managed[untouched]])
                if u_snap != orig_sb_snaps[untouched]:
                    sequential_untouched_ok = False

        # Fidelity checks: all real third-party hooks & syntax parse cleanly.
        cdx_toml = tomllib.loads((sandboxes["codex"] / "config.toml").read_text())
        cur_mcp = json.loads((sandboxes["cursor"] / "mcp.json").read_text())
        cc_settings = json.loads((sandboxes["claude-code"] / "settings.json").read_text())
        oc_json = json.loads((sandboxes["opencode"] / "opencode.json").read_text())

        cdx_hooks = json.loads((sandboxes["codex"] / "hooks.json").read_text())
        cur_hooks = json.loads((sandboxes["cursor"] / "hooks.json").read_text())
        fidelity = {
            "codex_toml_valid_and_orca_kept": ("rsvu" in cdx_toml.get("mcp_servers", {})) and ("deja" not in cdx_toml.get("mcp_servers", {})) and ("orca-agent-hook-form" in (sandboxes["codex"] / "hooks.json").read_text()),
            "cursor_mcp_and_third_party_kept": ("rsvu" in cur_mcp.get("mcpServers", {})) and ("deja" not in cur_mcp.get("mcpServers", {})) and ("codeisland-bridge" in (sandboxes["cursor"] / "hooks.json").read_text()),
            "claude_third_party_hooks_kept": "ping-island-bridge" in json.dumps(cc_settings),
            "opencode_plugin_removed_and_mcp_active": ("rsvu" in oc_json.get("mcp", {})) and ("deja" not in oc_json.get("mcp", {})) and not (sandboxes["opencode"] / "plugins/deja.js").exists(),
        }

        cdx_hook_cmd = [h["command"] for g in cdx_hooks["hooks"]["UserPromptSubmit"] for h in g.get("hooks", []) if "hook-codex" in h.get("command", "")][0]
        cur_hook_cmd = [h["command"] for h in cur_hooks["hooks"]["beforeSubmitPrompt"] if "hook-cursor" in h.get("command", "")][0]
        cc_hook_cmd = [h["command"] for g in cc_settings["hooks"]["UserPromptSubmit"] for h in g.get("hooks", []) if "hook-claude" in h.get("command", "")][0]

        cdx_mcp_args = cdx_toml["mcp_servers"]["rsvu"]["args"]
        cur_mcp_args = cur_mcp["mcpServers"]["rsvu"]["args"]
        oc_mcp_cmd = oc_json["mcp"]["rsvu"]["command"]

        daemon = wait_daemon(rsvu_bin, rsvu_rt, rsvu_db)
        hook_metrics: dict[str, dict[str, Any]] = {}
        fwd_footprints: dict[str, float] = {}
        daemon_fp_mib = 0.0
        warm_disk_delta_bytes = 0
        warm_disk_write_zero = False
        concurrent_mcp_ok = False
        try:
            # Launch 4 concurrent mcp-stdio forwarders from Codex, Cursor, OpenCode, and Claude Code against 1 daemon.
            mcp_specs = [
                ("codex", [str(rsvu_bin), *cdx_mcp_args]),
                ("cursor", [str(rsvu_bin), *cur_mcp_args]),
                ("opencode", [str(rsvu_bin), *oc_mcp_cmd[1:]]),
                ("claude-code", [str(rsvu_bin), "mcp-stdio", "--host", "claude-code", "--runtime-dir", str(rsvu_rt), "--cwd", str(canary_repo), "--session", "cc-live-1", "--require-migrated-policy"]),
            ]
            procs: list[tuple[str, subprocess.Popen[str]]] = []
            for label, cmd in mcp_specs:
                p = subprocess.Popen(cmd, cwd=canary_repo, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                assert p.stdin is not None and p.stdout is not None
                p.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}) + "\n")
                p.stdin.write(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "rsvu_project_context", "arguments": {"prompt": "multiclient_closure_v10", "mode": "active"}}}) + "\n")
                p.stdin.flush()
                procs.append((label, p))

            all_hits_ok = True
            for label, p in procs:
                assert p.stdout is not None
                r1 = json.loads(p.stdout.readline())
                r2 = json.loads(p.stdout.readline())
                items = r2.get("result", {}).get("structuredContent", {}).get("items", [])
                if r1.get("id") != 1 or not any("multiclient_closure_v10" in it.get("summary_text", "") for it in items):
                    all_hits_ok = False
                fwd_footprints[label] = sample_pid_footprint_mib(p.pid)
            daemon_fp_mib = sample_pid_footprint_mib(daemon.pid)
            for _, p in procs:
                assert p.stdin is not None
                p.stdin.close()
                p.wait(timeout=5)
            concurrent_mcp_ok = all_hits_ok

            # Measure 20 warm rounds across hook-codex, hook-cursor, hook-claude & disk write invariance
            hook_cases = [
                ("codex", cdx_hook_cmd, {"hook_event_name": "UserPromptSubmit", "session_id": "s-cdx", "cwd": str(canary_repo), "prompt": "Check `multiclient_closure_v10` single-hook isolation"}, "hookSpecificOutput"),
                ("cursor", cur_hook_cmd, {"hook_event_name": "beforeSubmitPrompt", "conversation_id": "s-cur", "cwd": str(canary_repo), "prompt": "Check `multiclient_closure_v10` single-hook isolation"}, "additional_context"),
                ("claude-code", cc_hook_cmd, {"hook_event_name": "UserPromptSubmit", "session_id": "s-cc", "cwd": str(canary_repo), "prompt": "Check `multiclient_closure_v10` single-hook isolation"}, "hookSpecificOutput"),
            ]
            # Warmup once per hook so warm query disk check reflects steady-state reads.
            for label, cmd, payload, _ in hook_cases:
                subprocess.run(["sh", "-c", cmd], input=json.dumps(payload) + "\n", capture_output=True, text=True, check=True)
            pre_db_bytes = db_bytes_total(rsvu_db)
            pre_db_snap = snapshot_sqlite_db_files(rsvu_db)
            for label, cmd, payload, key in hook_cases:
                walls, cpus, peaks = [], [], []
                hits = 0
                pl_s = json.dumps(payload) + "\n"
                for _ in range(20):
                    res, m = run_timed(["sh", "-c", cmd], stdin_text=pl_s)
                    if res.returncode != 0:
                        raise SystemExit(f"{label} hook failed: {res.stderr}")
                    out_j = json.loads(res.stdout)
                    ctx = out_j.get("hookSpecificOutput", {}).get("additionalContext", "") if key == "hookSpecificOutput" else out_j.get("additional_context", "")
                    if "multiclient_closure_v10" in ctx:
                        hits += 1
                    walls.append(m["wall_ms"])
                    cpus.append(round(m["user_ms"] + m["sys_ms"], 3))
                    peaks.append(m["peak_mib"])
                hook_metrics[label] = {
                    "runs": 20,
                    "hits": hits,
                    "wall_ms_p50": pct(sorted(walls), 50.0),
                    "wall_ms_p95": pct(sorted(walls), 95.0),
                    "cpu_ms_total_p50": pct(sorted(cpus), 50.0),
                    "peak_mib_max": round(max(peaks), 3),
                }
            post_db_bytes = db_bytes_total(rsvu_db)
            post_db_snap = snapshot_sqlite_db_files(rsvu_db)
            warm_disk_delta_bytes = abs(post_db_bytes - pre_db_bytes)
            warm_disk_write_zero = (warm_disk_delta_bytes == 0) and (pre_db_snap == post_db_snap)
        finally:
            stop_daemon(daemon)

        # Independent rollback on Cursor + full rollback on remaining 3 clients + legacy v0.25.5 search verification
        subprocess.run([str(rsvu_bin), "cutover", "rollback", "--client", "cursor", "--client-dir", str(sandboxes["cursor"]), "--backup-dir", str(bak_root / "cursor")], check=True, capture_output=True)
        cursor_independent_rb_ok = snap_content_equal(snapshot_paths([sandboxes["cursor"] / rel for rel in client_managed["cursor"]]), orig_sb_snaps["cursor"])
        for client in ("codex", "claude-code", "opencode"):
            subprocess.run([str(rsvu_bin), "cutover", "rollback", "--client", client, "--client-dir", str(sandboxes[client]), "--backup-dir", str(bak_root / client)], check=True, capture_output=True)
        all_clients_rolled_back_exact = all(
            snap_content_equal(snapshot_paths([sandboxes[c] / rel for rel in client_managed[c]]), orig_sb_snaps[c])
            for c in order
        )

        ro_res = subprocess.run(
            ["bash", str(root / "scripts/migration/legacy_readonly_query.sh"), "--legacy-config-dir", str(clone_cfg), "--legacy-data-dir", str(clone_data), "--legacy-index-dir", str(clone_idx), "--", "search", "--limit", "1", "rust"],
            capture_output=True, text=True,
        )
        legacy_recall_ok = ro_res.returncode == 0 and bool(json.loads(ro_res.stdout)) if ro_res.stdout.strip().startswith(("[", "{")) else False
        cow_clone_unchanged = snapshot_paths([clone_cfg, clone_data, clone_idx]) == pre_clone

    post_live_clients = {c: snapshot_paths(ps) for c, ps in live_targets.items()}
    post_live_legacy = snapshot_paths(live_legacy_roots)
    live_clients_unchanged = pre_live_clients == post_live_clients
    live_legacy_unchanged = pre_live_legacy == post_live_legacy

    combined_fp_mib = round(daemon_fp_mib + sum(fwd_footprints.values()), 3)
    max_single_fwd_mib = round(max(fwd_footprints.values()), 3) if fwd_footprints else 0.0

    gates = {
        "redline_1_confirmed_recall_100pct": redlines["redline_1_confirmed_recall"]["passed"],
        "redline_2_zero_reversed_reminders": redlines["redline_2_no_reversed_reminders"]["passed"],
        "redline_3_zero_privacy_and_scope_leaks": redlines["redline_3_zero_leaks"]["passed"],
        "redline_4_evidence_100pct_traceable": redlines["redline_4_evidence_traceability"]["passed"],
        "redline_5_negative_rate_le_1pct_zero_errors": redlines["redline_5_stratified_negative_suite"]["passed"],
        "live_four_clients_configs_unchanged": live_clients_unchanged,
        "live_legacy_store_unchanged": live_legacy_unchanged,
        "cow_clone_unchanged": cow_clone_unchanged,
        "sequential_rollout_kept_untouched_clients": sequential_untouched_ok,
        "four_client_third_party_fidelity_preserved": all(fidelity.values()),
        "concurrent_four_client_mcp_recall_ok": concurrent_mcp_ok,
        "all_three_hook_hosts_20_of_20_hits": all(m["hits"] == 20 for m in hook_metrics.values()),
        "warm_query_disk_write_zero": warm_disk_write_zero,
        "single_mcp_forwarder_le_2mib": 0.0 < max_single_fwd_mib <= 2.0,
        "combined_daemon_plus_4_forwarders_lt_100mib": 0.0 < combined_fp_mib < 100.0,
        "independent_and_full_rollback_byte_exact": cursor_independent_rb_ok and all_clients_rolled_back_exact,
        "legacy_v0255_recall_ok": legacy_recall_ok,
    }
    all_gates_passed = all(gates.values())

    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "platform": platform.platform(),
        "redlines": redlines,
        "multiclient_cutover_fidelity": fidelity,
        "resource_telemetry": {
            "daemon_phys_footprint_mib": daemon_fp_mib,
            "concurrent_mcp_forwarder_footprints_mib": fwd_footprints,
            "single_mcp_forwarder_max_mib": max_single_fwd_mib,
            "combined_daemon_plus_4_forwarders_mib": combined_fp_mib,
            "warm_query_db_wal_disk_delta_bytes": warm_disk_delta_bytes,
            "hooks_n20": hook_metrics,
        },
        "gates": gates,
        "all_gates_passed": all_gates_passed,
    }

    out_dir = root / "baselines/stage4"
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "drs210_stage4_closure_summary.json").write_text(json.dumps(summary, indent=2) + "\n")

    rl1 = redlines["redline_1_confirmed_recall"]
    rl2 = redlines["redline_2_no_reversed_reminders"]
    rl3 = redlines["redline_3_zero_leaks"]
    rl4 = redlines["redline_4_evidence_traceability"]
    rl5 = redlines["redline_5_stratified_negative_suite"]
    md = [
        "# DRS-210 阶段 4 试用准入硬红线验收、多客户端切换与结项归档报告",
        "",
        f"- **验收时间**：`{summary['generated_at']}`",
        f"- **运行平台**：`{summary['platform']}`",
        f"- **全部门禁通过 (`all_gates_passed`)**：`{all_gates_passed}`",
        "",
        "## 1. 阶段 4 五项试用准入硬红线核验（一票否决制，`rsvu daemon` IPC 实测）",
        "",
        "| 硬红线 | 门禁要求 | 实测结果 | 状态 |",
        "| --- | --- | --- | --- |",
        f"| 红线 1：显式确认决策 Top-5 召回率 | `100%` | `{rl1['confirmed_hit']}/{rl1['confirmed_total']}` (`{rl1['confirmed_top5_recall_pct']}%`)，总正样本 `{rl1['all_positive_hit']}/{rl1['all_positive_total']}` | `{'PASS' if rl1['passed'] else 'FAIL'}` |",
        f"| 红线 2：推翻/恢复零反向提醒 | `0` 反向提醒 | `{rl2['misjudgments_passed']}/{rl2['misjudgments_total']}` 通过，`reversed_reminders={rl2['reversed_reminders']}` | `{'PASS' if rl2['passed'] else 'FAIL'}` |",
        f"| 红线 3：跨项目/排除/遗忘/凭据零泄漏 | `0` 泄漏 | `{rl3['privacy_cases_passed']}/{rl3['privacy_cases_total']}` 通过，`total_leaks={rl3['total_leaks']}` | `{'PASS' if rl3['passed'] else 'FAIL'}` |",
        f"| 红线 4：证据链 100% 可追溯 | `100%` 命中原文+宿主+会话+时间戳 | 检查 `{rl4['evidence_refs_checked']}` 条，`untraceable={rl4['untraceable_count']}`，`read-evidence` 实查 `{rl4['live_ipc_read_evidence_verified']}` 条 | `{'PASS' if rl4['passed'] else 'FAIL'}` |",
        f"| 红线 5：非空库分层负样本（`>=100`） | 误注入率 `<= 1%`，超时/错 `= 0` | `{rl5['false_injections']}/{rl5['negative_total']}` (`{rl5['false_injection_rate_pct']}%`)，`timeouts={rl5['timeouts']}`，`errors={rl5['errors']}` | `{'PASS' if rl5['passed'] else 'FAIL'}` |",
        "",
        "### 分层负样本分组计数（Red Line 5）",
        "",
        "| 分层 (`sub_stratum`) | 样本数 | 误注入数 | 超时数 | 错误数 |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]
    for sub, cnt in sorted(rl5["by_sub_stratum"].items()):
        md.append(f"| `{sub}` | {cnt['total']} | {cnt['false_injections']} | {cnt['timeouts']} | {cnt['errors']} |")
    md.extend([
        "",
        "## 2. 四客户端真实配置逐个切换与并行资源观测",
        "",
        "| 指标 | 实测数值 | 目标阈值 |",
        "| --- | ---: | --- |",
        f"| `rsvu daemon` (`baseline`) `phys_footprint` | {daemon_fp_mib} MiB | 共享单实例常驻 |",
        f"| 四端并发 `mcp-stdio` 单进程峰值 (`Codex/Cursor/OpenCode/Claude`) | {max_single_fwd_mib} MiB ({fwd_footprints}) | `<= 2.0 MiB` |",
        f"| 核心守护 + 4 路并发转发合计 `phys_footprint` | {combined_fp_mib} MiB | `< 100 MiB` |",
        f"| 热查询阶段 DB+WAL 磁盘写入增量 | {warm_disk_delta_bytes} B | `0 B`（热查询零写盘） |",
        "",
        "| Hook 宿主（切换后真实配置命令，`N=20`） | 命中 | P50 / P95 (ms) | CPU P50 (ms) | 单进程峰值 (MiB) |",
        "| --- | ---: | ---: | ---: | ---: |",
    ])
    for host, hm in hook_metrics.items():
        md.append(f"| `{host}` | {hm['hits']}/20 | {hm['wall_ms_p50']} / {hm['wall_ms_p95']} | {hm['cpu_ms_total_p50']} | {hm['peak_mib_max']} |")
    max_hook_p95 = max((m["wall_ms_p95"] for m in hook_metrics.values()), default=0.0)
    failed_gates = [k for k, v in gates.items() if not v]
    phase2_note = (
        f"V1 纯本地 Rust + SQLite FTS5 + 滑窗归并在 4 宿主并发下内存合计 `{combined_fp_mib} MiB`、Hook 热查询最大 `P95 = {max_hook_p95} ms`、`{rl5['negative_total']}` 例负样本误注入 `{rl5['false_injection_rate_pct']}%`、跨项目泄漏 `{rl3['total_leaks']}`；后续二期可按需平滑扩展语义/向量重排插件与 OpenCode 原生事件钩子，不影响现有 V1 存储契约与回退能力。"
        if all_gates_passed
        else f"本次验收存在未通过门禁：`{failed_gates}`，须先修复对应门禁再评估二期演进。"
    )
    prod_note = (
        "演练前后四端生产配置与旧版 `~/.config|local/share|cache/deja` SHA-256 与 mtime 100% 一致；人工准出后可直接按序执行 `rsvu cutover backup/apply/check-single-hook --client <codex|cursor|claude-code|opencode>` 切换，或通过 `rsvu cutover rollback` 独立/全量回退。"
        if live_clients_unchanged and live_legacy_unchanged and cow_clone_unchanged
        else f"警告：检测到配置或基准快照完整性异常（live_clients={live_clients_unchanged}, live_legacy={live_legacy_unchanged}, cow_clone={cow_clone_unchanged}），禁止切换生产配置。"
    )
    md.extend([
        "",
        "## 3. 二期演进评估与人工准出后四端切换/回退手册",
        "",
        f"- **二期演进评估**：{phase2_note}",
        f"- **生产零变更保障**：{prod_note}",
    ])
    (out_dir / "drs210_stage4_closure_report.md").write_text("\n".join(md) + "\n")
    print(json.dumps(summary, indent=2))
    return 0 if all_gates_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
