//! End-to-end verification of `DRS-208` legacy read-only inventory, path/symlink isolation,
//! redacted `notes.jsonl` / `.deja/memory.jsonl` import, and `read-evidence`/`hook-prompt` recall.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::Command;

use rsvu_core::sha256_parts;
use serde_json::{Value, json};

fn rsvu_bin() -> &'static str {
    env!("CARGO_BIN_EXE_rsvu")
}

fn init_git(dir: &Path) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(dir)?;
    for args in [
        &["init"][..],
        &["config", "user.email", "t@rsvu.local"][..],
        &["config", "user.name", "T"][..],
    ] {
        let out = Command::new("git").current_dir(dir).args(args).output()?;
        assert!(out.status.success(), "git {args:?} failed");
    }
    fs::write(dir.join("README.md"), "seed\n")?;
    Command::new("git")
        .current_dir(dir)
        .args(["add", "README.md"])
        .output()?;
    Command::new("git")
        .current_dir(dir)
        .args(["commit", "-m", "init"])
        .output()?;
    Ok(())
}

fn run_ok(args: &[&str]) -> Result<Value, Box<dyn std::error::Error>> {
    let out = Command::new(rsvu_bin()).args(args).output()?;
    assert!(
        out.status.success(),
        "rsvu {args:?} failed: stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(serde_json::from_slice(&out.stdout)?)
}

fn run_search(db: &str, cwd: &str, query: &str) -> Result<Value, Box<dyn std::error::Error>> {
    run_ok(&[
        "search",
        "--db",
        db,
        "--cwd",
        cwd,
        "--host",
        "codex",
        "--session",
        "probe-1",
        "--query",
        query,
    ])
}

fn run_fail(args: &[&str]) -> Result<std::process::Output, Box<dyn std::error::Error>> {
    let out = Command::new(rsvu_bin()).args(args).output()?;
    assert!(!out.status.success(), "expected failure for rsvu {args:?}");
    Ok(out)
}

fn write_jsonl(path: &Path, rows: &[Value]) -> Result<(), Box<dyn std::error::Error>> {
    let body = rows
        .iter()
        .map(serde_json::to_string)
        .collect::<Result<Vec<_>, _>>()?
        .join("\n");
    fs::write(path, format!("{body}\n"))?;
    Ok(())
}

fn build_djsess01(entries: &[(&str, &str, &str, &str, &str)]) -> Vec<u8> {
    let mut sorted = entries.to_vec();
    sorted.sort_by(|a, b| a.0.cmp(b.0));
    let mut buf = vec![0_u8; 32];
    let mut dir = Vec::new();
    for (key, id, harness, project, source_path) in &sorted {
        let k_off = buf.len() as u64;
        buf.extend_from_slice(key.as_bytes());
        let v_off = buf.len() as u64;
        let mut val = Vec::new();
        for s in [id, harness, project, source_path] {
            let mut len = s.len() as u64;
            while len >= 0x80 {
                val.push((len as u8 & 0x7f) | 0x80);
                len >>= 7;
            }
            val.push(len as u8);
            val.extend_from_slice(s.as_bytes());
        }
        buf.extend_from_slice(&val);
        dir.extend_from_slice(&k_off.to_le_bytes());
        dir.extend_from_slice(&v_off.to_le_bytes());
        dir.extend_from_slice(&(key.len() as u32).to_le_bytes());
        dir.extend_from_slice(&(val.len() as u32).to_le_bytes());
    }
    let dir_off = buf.len() as u64;
    buf.extend_from_slice(&dir);
    buf[0..8].copy_from_slice(b"DJSESS01");
    buf[8..12].copy_from_slice(&1_u32.to_le_bytes());
    buf[12..16].copy_from_slice(&(sorted.len() as u32).to_le_bytes());
    buf[16..24].copy_from_slice(&dir_off.to_le_bytes());
    let sum_hex = sha256_parts(&[&buf]);
    for i in 0..32 {
        let byte = u8::from_str_radix(&sum_hex[i * 2..i * 2 + 2], 16).unwrap_or(0);
        buf.push(byte);
    }
    buf
}

fn snapshot_tree(root: &Path) -> Result<BTreeMap<String, String>, Box<dyn std::error::Error>> {
    let mut map = BTreeMap::new();
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let p = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if p.is_file() {
            let bytes = fs::read(&p)?;
            map.insert(name, sha256_parts(&[&bytes]));
        }
    }
    Ok(map)
}

#[test]
fn imports_redacted_notes_and_repo_memory_traceably_and_verifies_isolation_and_inventory()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = tmp.path();
    let repo = base.join("app-repo");
    init_git(&repo)?;
    let repo_s = repo.to_string_lossy().into_owned();

    let leg_cfg = base.join("deja-cfg");
    let leg_data = base.join("deja-data");
    let leg_idx = base.join("deja-idx");
    fs::create_dir_all(&leg_cfg)?;
    fs::create_dir_all(&leg_data)?;
    fs::create_dir_all(&leg_idx)?;
    fs::create_dir_all(repo.join(".deja"))?;

    fs::write(
        leg_cfg.join("config.toml"),
        "[index]\nexclude_projects = [\"private-dir\"]\n",
    )?;
    fs::write(leg_cfg.join("tombstones"), "codex:forgotten-note-sess\n")?;

    let live_src = base.join("present.jsonl");
    fs::write(&live_src, "{}\n")?;
    let bin = build_djsess01(&[
        (
            "codex:s1",
            "s1",
            "codex",
            "app-repo",
            &live_src.to_string_lossy(),
        ),
        (
            "claude:s2",
            "s2",
            "claude",
            "app-repo",
            "/nonexistent/gone.jsonl",
        ),
    ]);
    fs::write(leg_idx.join("sessions.bin"), bin)?;

    let notes_file = leg_data.join("notes.jsonl");
    write_jsonl(
        &notes_file,
        &[
            json!({"ts":"2026-04-01","project":repo,"title":"LegacyAuthRule","text":"Always rotate staging token Bearer sk-projsecret9988776655443322 before deploy","kind":"decision","state":"active"}),
            json!({"ts":"2026-04-02","project":repo,"text":"supersededtok1122 dropped","state":"superseded"}),
            json!({"ts":"2026-04-03","project":repo,"session":"forgotten-note-sess","text":"forgottennote3344 hidden"}),
        ],
    )?;
    write_jsonl(
        &repo.join(".deja/memory.jsonl"),
        &[
            json!({"id":"rm-1","kind":"rejected","text":"LegacyRepoMemRule avoid blocking filesystem watcher","files":["src/main.rs"],"date":"2026-04-01"}),
        ],
    )?;

    let before_idx = snapshot_tree(&leg_idx)?;
    let before_data = snapshot_tree(&leg_data)?;
    let inv = run_ok(&[
        "inventory-legacy",
        "--legacy-config-dir",
        &leg_cfg.to_string_lossy(),
        "--legacy-data-dir",
        &leg_data.to_string_lossy(),
        "--legacy-index-dir",
        &leg_idx.to_string_lossy(),
        "--repo",
        &repo_s,
    ])?;
    assert_eq!(inv["total_indexed_sessions"], 2);
    assert_eq!(inv["orphan_sessions_total"], 1);
    assert_eq!(inv["recoverable_sessions_total"], 1);
    assert_eq!(snapshot_tree(&leg_idx)?, before_idx);
    assert_eq!(snapshot_tree(&leg_data)?, before_data);

    let db = base.join("rsvu-isolated").join("rsvu.db");
    let rt = base.join("rsvu-runtime");
    let db_s = db.to_string_lossy().into_owned();
    run_ok(&["init-db", "--db", &db_s])?;

    let iso_ok = run_ok(&[
        "check-isolation",
        "--db",
        &db_s,
        "--runtime-dir",
        &rt.to_string_lossy(),
        "--legacy-config-dir",
        &leg_cfg.to_string_lossy(),
        "--legacy-data-dir",
        &leg_data.to_string_lossy(),
        "--legacy-index-dir",
        &leg_idx.to_string_lossy(),
    ])?;
    assert_eq!(iso_ok["isolated"], true);

    let bad_db = leg_idx.join("bad.db");
    let ov = run_fail(&[
        "check-isolation",
        "--db",
        &bad_db.to_string_lossy(),
        "--runtime-dir",
        &rt.to_string_lossy(),
        "--legacy-config-dir",
        &leg_cfg.to_string_lossy(),
        "--legacy-data-dir",
        &leg_data.to_string_lossy(),
        "--legacy-index-dir",
        &leg_idx.to_string_lossy(),
    ])?;
    let ov_json: Value = serde_json::from_slice(&ov.stdout)?;
    assert_eq!(ov_json["isolated"], false);

    #[cfg(unix)]
    {
        let link_rt = base.join("symlink-rt");
        std::os::unix::fs::symlink(&leg_data, &link_rt)?;
        run_fail(&[
            "check-isolation",
            "--db",
            &db_s,
            "--runtime-dir",
            &link_rt.to_string_lossy(),
            "--legacy-config-dir",
            &leg_cfg.to_string_lossy(),
            "--legacy-data-dir",
            &leg_data.to_string_lossy(),
            "--legacy-index-dir",
            &leg_idx.to_string_lossy(),
        ])?;
    }

    run_ok(&[
        "migrate-legacy-policy",
        "--db",
        &db_s,
        "--legacy-config-dir",
        &leg_cfg.to_string_lossy(),
        "--legacy-index-dir",
        &leg_idx.to_string_lossy(),
    ])?;
    let imp = run_ok(&[
        "import-legacy-assets",
        "--db",
        &db_s,
        "--notes-file",
        &notes_file.to_string_lossy(),
        "--repo",
        &repo_s,
        "--require-migrated-policy",
    ])?;
    assert_eq!(imp["notes_report"]["entries_imported"], 1);
    assert_eq!(imp["notes_report"]["entries_redacted"], 1);
    assert_eq!(imp["notes_report"]["entries_skipped_state"], 1);
    assert_eq!(imp["notes_report"]["entries_excluded"], 1);
    assert_eq!(imp["repo_memory_report"]["entries_imported"], 1);

    let secret_hits = run_search(&db_s, &repo_s, "projsecret9988776655443322")?;
    assert_eq!(secret_hits["hits"].as_array().map_or(99, Vec::len), 0);
    let hidden_hits = run_search(&db_s, &repo_s, "supersededtok1122")?;
    assert_eq!(hidden_hits["hits"].as_array().map_or(99, Vec::len), 0);
    let gone_hits = run_search(&db_s, &repo_s, "forgottennote3344")?;
    assert_eq!(gone_hits["hits"].as_array().map_or(99, Vec::len), 0);

    let note_hits = run_search(&db_s, &repo_s, "LegacyAuthRule")?;
    let ptr = &note_hits["hits"]
        .as_array()
        .and_then(|a| a.first())
        .and_then(|h| h["evidence"].as_array())
        .and_then(|e| e.first())
        .cloned()
        .ok_or("missing note search hit evidence pointer")?;
    let ev = run_ok(&[
        "read-evidence",
        "--db",
        &db_s,
        "--cwd",
        &repo_s,
        "--target-host",
        ptr["host"].as_str().unwrap_or(""),
        "--target-source",
        ptr["source_id"].as_str().unwrap_or(""),
        "--target-session",
        ptr["session_id"].as_str().unwrap_or(""),
        "--offset",
        &ptr["evidence_offset"].as_i64().unwrap_or(0).to_string(),
    ])?;
    let ev_str = serde_json::to_string(&ev)?;
    assert!(ev_str.contains("[legacy-note]"));
    assert!(ev_str.contains("[REDACTED:"));
    assert!(!ev_str.contains("projsecret9988776655443322"));

    let hook_out = Command::new(rsvu_bin())
        .args([
            "hook-prompt",
            "--db",
            &db_s,
            "--cwd",
            &repo_s,
            "--host",
            "codex",
            "--session",
            "probe-1",
            "--prompt",
            "check LegacyRepoMemRule for filesystem watcher",
        ])
        .output()?;
    assert!(hook_out.status.success());
    let hook_str = String::from_utf8_lossy(&hook_out.stdout);
    assert!(
        hook_str.contains("[legacy-repo-memory]"),
        "hook_str={hook_str}"
    );
    assert!(
        hook_str.contains("LegacyRepoMemRule"),
        "hook_str={hook_str}"
    );
    Ok(())
}

#[test]
fn cross_repo_ids_do_not_collide_metadata_is_redacted_and_symlink_config_is_never_mutated()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let base = tmp.path();
    let repo_one = base.join("repo-one");
    let repo_two = base.join("repo-two");
    init_git(&repo_one)?;
    init_git(&repo_two)?;
    fs::create_dir_all(repo_one.join(".deja"))?;
    fs::create_dir_all(repo_two.join(".deja"))?;

    write_jsonl(
        &repo_one.join(".deja/memory.jsonl"),
        &[
            json!({"id":"m1","kind":"decision","text":"repouniq1111 keep pool small","commit":"sk-metadataleak8877665544332211","date":"2026-04-01"}),
        ],
    )?;
    write_jsonl(
        &repo_two.join(".deja/memory.jsonl"),
        &[
            json!({"id":"m1","kind":"decision","text":"repouniq2222 keep batch atomic","date":"2026-04-02"}),
        ],
    )?;
    let notes_file = base.join("notes.jsonl");
    write_jsonl(
        &notes_file,
        &[
            json!({"ts":"sk-notetsleak7766554433221100","project":repo_one,"title":"NoteMetaRule","text":"plain body","state":"active"}),
        ],
    )?;

    let db = base.join("rsvu.db");
    let db_s = db.to_string_lossy().into_owned();
    let leg_cfg = base.join("cfg");
    let leg_idx = base.join("idx");
    fs::create_dir_all(&leg_cfg)?;
    fs::create_dir_all(&leg_idx)?;
    run_ok(&["init-db", "--db", &db_s])?;
    run_ok(&[
        "migrate-legacy-policy",
        "--db",
        &db_s,
        "--legacy-config-dir",
        &leg_cfg.to_string_lossy(),
        "--legacy-index-dir",
        &leg_idx.to_string_lossy(),
    ])?;
    let imp = run_ok(&[
        "import-legacy-assets",
        "--db",
        &db_s,
        "--notes-file",
        &notes_file.to_string_lossy(),
        "--repo",
        &repo_one.to_string_lossy(),
        "--repo",
        &repo_two.to_string_lossy(),
        "--require-migrated-policy",
    ])?;
    assert_eq!(imp["notes_report"]["entries_redacted"], 1);
    assert_eq!(imp["repo_memory_report"]["entries_imported"], 2);
    assert_eq!(imp["repo_memory_report"]["entries_redacted"], 1);

    let r1 = run_search(&db_s, &repo_one.to_string_lossy(), "repouniq1111")?;
    let r2 = run_search(&db_s, &repo_two.to_string_lossy(), "repouniq2222")?;
    assert_eq!(r1["hits"].as_array().map_or(0, Vec::len), 1);
    assert_eq!(r2["hits"].as_array().map_or(0, Vec::len), 1);
    assert_eq!(
        run_search(
            &db_s,
            &repo_one.to_string_lossy(),
            "metadataleak8877665544332211"
        )?["hits"]
            .as_array()
            .map_or(99, Vec::len),
        0
    );
    assert_eq!(
        run_search(
            &db_s,
            &repo_one.to_string_lossy(),
            "notetsleak7766554433221100"
        )?["hits"]
            .as_array()
            .map_or(99, Vec::len),
        0
    );

    #[cfg(unix)]
    if Command::new("which")
        .arg("deja")
        .output()
        .is_ok_and(|o| o.status.success())
    {
        let canary = base.join("live_real_config.toml");
        let original = "dir = \"/nonexistent/outside\"\nexclude_projects = [\"keep\"]\n";
        fs::write(&canary, original)?;
        std::os::unix::fs::symlink(&canary, leg_cfg.join("config.toml"))?;
        let leg_data = base.join("data");
        fs::create_dir_all(&leg_data)?;
        let script = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../scripts/migration/legacy_readonly_query.sh");
        let _ = Command::new("bash")
            .arg(&script)
            .args([
                "--legacy-config-dir",
                &leg_cfg.to_string_lossy(),
                "--legacy-data-dir",
                &leg_data.to_string_lossy(),
                "--legacy-index-dir",
                &leg_idx.to_string_lossy(),
                "--",
                "search",
                "--limit",
                "1",
                "rust",
            ])
            .output()?;
        assert_eq!(fs::read_to_string(&canary)?, original);
    }
    Ok(())
}
