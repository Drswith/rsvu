//! Round 3 E2E regression verifying failed first `rsvu install` leaves no stale backup manifest.
#![forbid(unsafe_code)]

use std::fs;
use std::process::Command;

fn rsvu_bin() -> &'static str {
    env!("CARGO_BIN_EXE_rsvu")
}

#[test]
fn failed_first_install_with_unbalanced_guidance_leaves_no_stale_backup_manifest()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempfile::tempdir()?;
    let home = tmp.path().join("r3-home");
    let codex_dir = home.join(".codex");
    fs::create_dir_all(&codex_dir)?;
    let agents_md = codex_dir.join("AGENTS.md");
    fs::write(
        &agents_md,
        "# Broken User Guidance\n<!-- rsvu:guidance:start -->\nunclosed block\n",
    )?;

    let home_s = home.to_string_lossy().into_owned();
    let fail_out = Command::new(rsvu_bin())
        .args(["install", "--skip-sync", "--home-dir", &home_s, "--json"])
        .output()?;
    assert!(
        !fail_out.status.success(),
        "expected unbalanced AGENTS.md to fail install"
    );
    assert!(
        !home
            .join(".local/share/rsvu/cutover-backups/codex/manifest.sha256.json")
            .exists(),
        "failed first install must not leave stale backup manifest behind"
    );

    fs::write(
        &agents_md,
        "# Fixed User Guidance\n\n- Keep modules under 500 lines.\n",
    )?;
    let ok_out = Command::new(rsvu_bin())
        .args(["install", "--skip-sync", "--home-dir", &home_s, "--json"])
        .output()?;
    assert!(
        ok_out.status.success(),
        "retry after fixing AGENTS.md failed: stderr={}",
        String::from_utf8_lossy(&ok_out.stderr)
    );
    let merged = fs::read_to_string(&agents_md)?;
    assert!(merged.contains("# Fixed User Guidance"));
    assert!(merged.contains("<!-- rsvu:guidance:start -->"));
    Ok(())
}
