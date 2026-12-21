#!/usr/bin/env python3
"""CI Anti-Goodhart Literal Ceiling & Blind-Corpus N-Gram Leakage Gate (`DRS-289`).

Enforces four invariants across `crates/`:
1. Literal budget ceiling: production CJK string literals in `crates/rsvu-experience/src/*.rs`
   must stay strictly at or below `MAX_PROD_CJK_STRING_LITERALS` (reduced from 742 in PR #36
   and 735 in initial PR #37).
2. Hash-only OOD & retired-patch blacklist: zero SHA-256 matches against external OOD audit
   entities (checked across `rsvu-experience` `src/` and `tests/`), retired ad-hoc benchmark/modality
   patch phrases (checked across all production `crates/*/src/**/*.rs`), or independent review
   holdout example nouns/paths (checked across all production `crates/*/src/**/*.rs`), without
   storing any OOD plaintext in the repository.
3. Zero long-literal corpus leakage: no production string literal (`>= 5` CJK chars or `>= 4`
   English words, excluding output formatting templates) may appear verbatim inside any dialogue
   turn, manual note, or probe prompt in `fixtures/blind_v3/*.jsonl`.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path
from typing import Any

MAX_PROD_CJK_STRING_LITERALS = 725
_CJK_CHAR_RE = re.compile(r"[\u4e00-\u9fff]")
_EN_WORD_RE = re.compile(r"[a-z]{2,}")
_SUBTOKEN_RE = re.compile(r"[a-z0-9_]+(?:/[a-z0-9_.-]+)*\.[a-z0-9]+|[a-z0-9_]+|[\u4e00-\u9fff]{2,}")

FORBIDDEN_OOD_TOKEN_SHA256: frozenset[str] = frozenset({
    "0833db9b3e731fce6fc116102d5fb3c4d790d1079cdfbc747488b2dc064ab786",
    "276a8bc458036a1afdfcf2b9c8afac6572e5151ca79d8e716e260e8e28947aff",
    "2b0f39b2725288b5cdd27ba8afd0023d31034ce6dbf33575d367ec35b104aa25",
    "2e5aa0361aaffd9121d965204bff293f4a12be1e71208fea0cb44739a4356999",
    "34fb46c847bb9df96e5205a39d382f648a6e8dce1e014cd85b4ca6a88d88ed03",
    "8249d2c3468df10e22dbbcd6a3ddd4c6e9dd777783539e319b182bc21c61e682",
    "a38beffaa4c7b19b3c3b8ff02d5d6a1efaaa457baeb72820301b6446b46a7c3a",
    "bfef616c441e3b2b3a439f2516ecb6141e7482533e29b402fb793871ea4ce2f9",
    "c5487763a612464ed4ab503d0f86645145f635092ed8478061602665a8b1cf07",
    "e1608f75c5d7813f3d4031cb30bfb786507d98137538ff8e128a6ff74e84e643",
    "fab008f09c50907c943bccc5f49b221f48e601873b3d31be529b38663da36ffa",
})

# Includes both retired SCEN-08 / patch phrases and retired OOD modality one-offs + bare `换成`.
RETIRED_ADHOC_LITERAL_SHA256: frozenset[str] = frozenset({
    "03bed167366235051051f9619b740a5953e169b798eaea425ec5c2892fa0f597",
    "08a42cd5cb21f7b5f97e0576245898aaceda8d46de2c8bfe645b236aeed98286",
    "2a685d9146f7c286053dc289c529e67818e834d634d779cbc3feac3b6fe85b4f",
    "3096512339038260c2108d98a8d5210f0079d21c02c22ea0d7c1fd74016acc85",
    "32930a017a0ad22c938d9169f88160f613f965937aa834d9631f53b17fa956fa",
    "393d80e645bbbd46f61b4cafb09a05d6e21b6c12cfe0e665a4f6e65a28782cea",
    "3f1822fcecdbebfb906b5e94337f3996f6510be6c5348626eaa6839df3bd21af",
    "448dc4ba3a088fb2494b3d6bac91ca653dcb084ebe8db0606851c31e7f368351",
    "464db2b8f7a9d069e87599c7502594f934dc239adf3c24a304fee8ed0404707e",
    "4d96d952b7c8610520a7c48fb78d82d956cf572553faf62c939baa52a95185f6",
    "515692842be35328233903e7d5f5ff8654df8658efb3710da7798c7ac89adf5d",
    "59421bdf4f105eefb939f7f86ec0ddea6e8b02ebcee7fc108e406cc7f15d0178",
    "5d90258dc03e24d4e653c2429e242c3b042caf1632c7ac378b3ec210c2f3b330",
    "729f930030fd737a97abebccfcc1d69aa78b21f49d5d5858ebe3a06a7cf44bc2",
    "748b8a1ebf5fc51a83a23da44da554896053e02611d42a2e59de0eb5eb0e6f64",
    "794a49d557731929f86bb610ad2db7c77a6e8949ba8be09269d8940587c175d2",
    "7c7841ff3488e4baf4ce957ec84ae92f567b0eec6a10476bb45f3ec5b878778d",
    "7d949e4d862c74b255cc97185d8949e60921575a165c0cc30d25a57b20430277",
    "7e69486c2eb51e9649a69e699204b84b8278b9f947c96641f5c46f8ea5a0bda6",
    "83bb44a4d1bff64def94b07e09b65f1d0b8f411c0616f6cbc266cc505657bc53",
    "86d627c7e85a5570357cade9611f3b6859c3446a9c8eba207b58ad1c53023f49",
    "87507d63a2c727edcfc6facc8adddd8510866e35a4ccbf672d6dd0fed1e63355",
    "95891fdd1535f48ecbd284fca9ddd96b8b34f063ceb630b746fa5b664db98829",
    "986c73bc7a94f495e7932bf44b15dac1abed75e41786ff1a116bb5ffbfc54dfa",
    "9d531b7560d1aba295a5d81bc6badbec2e711b9e10a298fc42257b21b04d3651",
    "9d63fc613bf359955961734fd677661aa547c6de9750bf73eb2746624e36684e",
    "9f0a142827c2865f0a9afa653a6de8c9e6e95f7945eddf34e90b559cdd58b03c",
    "a0af20ddf556498b0187c811edd3273e13f601ad03c4d191388619b23899673a",
    "af91335128d82dce68ca78a826a4e4b01c7dcf7d4b63135232ed04d5de36abed",
    "b5613d4ff83009516b2d0b0e9a1fdc5c6c1875a082b8e298390b7b5c62f56ec3",
    "b63d958a645277aeafbaf6f65f2b71d0beee8366cf67cb2b48984aff2dc5a7ed",
    "b6f5d69ccf632c871370c9da3290e8c9f1eade7f21c167470e1cbc5ba1b1acae",
    "b814074010aedf6234fde85391d4c2ffe8ae8929f90fd7266240b5d5341319f8",
    "bd87223cc2641c3986fc59b6f67f366d5c50764812be86f450f89a2297acf829",
    "d7190752591d0505e0150c2441022c341cf21ef7c90bae5b1b16bab72dc100da",
    "df253194ff5c109b974f0506b5a2c7eabac864cd5398b5fc3e9295efb08d4871",
    "f23dbc7c904404cd2fb90a51c055f2ba45b4844bfec381061f04d2e7bb8a64ea",
    "fb670cb1ab9ac8af5349fbea57fe1677d436b76fc4d7ab34f37f19937884b8d7",
    "fd184074f01bd44fffddfc48280ec989fa824d05ab042db6d0a09257fe6ade82",
})

# SHA-256 digests of review holdout example nouns/paths forbidden anywhere in production `src/`.
FORBIDDEN_REVIEW_EXAMPLE_PROD_SHA256: frozenset[str] = frozenset({
    "238230c555fc927ea0b1a776280e6d304192f8651bc0d33768e0189b8bc307a5",
    "6e7ec1b658eb8c5d0043d49fd0ceda0ca5d9616dcdcdccff519333fb082ad223",
    "a6883d9b84643003942411d7702ff6b039e58ea34bc42623db862b7308bb36d8",
    "aed31c11881f20f3691240ece722db9c529d06e17515bb47208b1099c48591dc",
    "d50ab9b59747cd629048a6100f43f5e7aab1ed283b3c984fd1770f3522a823b2",
    "e37e7e864c58e1e96380229f66040d1852e73f5e80739aa742488ea869faecc1",
    "fbc01149fda792ccb5f0f17d7f0892ca1701dc1ca3b31d44842c9f702c3c1600",
})

_ALLOWED_OUTPUT_PREFIXES: tuple[str, ...] = (
    "Historical observations from past sessions",
    "已拍板采用：",
    "命令 `",
)


def strip_comments_and_extract_strings(rust_src: str) -> list[str]:
    """Lexically strips `//` and `/* */` comments and `'c'` char literals, returning `"..."` values."""
    literals: list[str] = []
    n = len(rust_src)
    i = 0
    while i < n:
        ch = rust_src[i]
        if ch == "/" and i + 1 < n and rust_src[i + 1] == "/":
            i += 2
            while i < n and rust_src[i] != "\n":
                i += 1
            continue
        if ch == "/" and i + 1 < n and rust_src[i + 1] == "*":
            i += 2
            depth = 1
            while i + 1 < n and depth > 0:
                if rust_src[i] == "/" and rust_src[i + 1] == "*":
                    depth += 1
                    i += 2
                elif rust_src[i] == "*" and rust_src[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            continue
        if ch == "'":
            if i + 2 < n and rust_src[i + 1] == "\\":
                end_q = rust_src.find("'", i + 3)
                if end_q != -1 and end_q - i <= 10:
                    i = end_q + 1
                    continue
            elif i + 2 < n and rust_src[i + 2] == "'":
                i += 3
                continue
            i += 1
            continue
        if ch == "r" and i + 1 < n and rust_src[i + 1] in ("#", '"'):
            hashes = 0
            j = i + 1
            while j < n and rust_src[j] == "#":
                hashes += 1
                j += 1
            if j < n and rust_src[j] == '"':
                close_pat = '"' + ("#" * hashes)
                end_idx = rust_src.find(close_pat, j + 1)
                if end_idx != -1:
                    literals.append(rust_src[j + 1 : end_idx])
                    i = end_idx + len(close_pat)
                    continue
        if ch == '"':
            i += 1
            buf: list[str] = []
            while i < n:
                c2 = rust_src[i]
                if c2 == "\\" and i + 1 < n:
                    buf.append(rust_src[i + 1])
                    i += 2
                    continue
                if c2 == '"':
                    i += 1
                    break
                buf.append(c2)
                i += 1
            literals.append("".join(buf))
            continue
        i += 1
    return literals


def _sha256_lower(s: str) -> str:
    return hashlib.sha256(s.lower().encode("utf-8")).hexdigest()


def _expand_candidates(norm: str) -> set[str]:
    candidates = {norm}
    for tok in _SUBTOKEN_RE.findall(norm):
        candidates.add(tok.lower())
    words = re.findall(r"[a-z0-9_.]{2,}", norm)
    for w_idx in range(len(words)):
        for span in (2, 3):
            if w_idx + span <= len(words):
                candidates.add(" ".join(words[w_idx : w_idx + span]))
    return candidates


def _load_blind_corpus_texts(repo_root: Path) -> list[tuple[str, str]]:
    texts: list[tuple[str, str]] = []
    blind_dir = repo_root / "fixtures" / "blind_v3"
    if not blind_dir.is_dir():
        return texts
    for fp in sorted(blind_dir.glob("*.jsonl")):
        for raw_ln in fp.read_text(encoding="utf-8").splitlines():
            stripped = raw_ln.strip()
            if not stripped or stripped.startswith("#"):
                continue
            sc = json.loads(stripped)
            sid = sc.get("scenario_id", fp.name)
            for st in sc.get("steps", ()):
                stid = st.get("step_id", "step")
                for t in st.get("turns", ()):
                    texts.append((f"{sid}:{stid}", str(t.get("text", "")).lower()))
                if st.get("note_text"):
                    texts.append((f"{sid}:{stid}:note", str(st["note_text"]).lower()))
                pr = st.get("probe")
                if isinstance(pr, dict):
                    texts.append((f"{sid}:{pr.get('probe_id', 'probe')}", str(pr.get("prompt", "")).lower()))
                    if pr.get("active_query"):
                        texts.append(
                            (
                                f"{sid}:{pr.get('probe_id', 'probe')}:aq",
                                str(pr["active_query"]).lower(),
                            )
                        )
    return texts


def audit_repository(
    repo_root: Path,
    *,
    extra_prod_literals: list[tuple[str, str]] | None = None,
) -> dict[str, Any]:
    exp_src_dir = repo_root / "crates" / "rsvu-experience" / "src"
    exp_test_dir = repo_root / "crates" / "rsvu-experience" / "tests"

    exp_prod_literals: list[tuple[str, str]] = []
    for rs in sorted(exp_src_dir.glob("*.rs")):
        raw = rs.read_text(encoding="utf-8")
        prod_part = raw.split("#[cfg(test)]", 1)[0]
        for lit in strip_comments_and_extract_strings(prod_part):
            exp_prod_literals.append((rs.name, lit))

    all_workspace_prod_literals: list[tuple[str, str]] = []
    for rs in sorted((repo_root / "crates").glob("*/src/**/*.rs")):
        raw = rs.read_text(encoding="utf-8")
        prod_part = raw.split("#[cfg(test)]", 1)[0]
        rel_name = rs.relative_to(repo_root / "crates").as_posix()
        for lit in strip_comments_and_extract_strings(prod_part):
            all_workspace_prod_literals.append((rel_name, lit))

    if extra_prod_literals:
        exp_prod_literals.extend(extra_prod_literals)
        all_workspace_prod_literals.extend(extra_prod_literals)

    test_literals: list[tuple[str, str]] = []
    if exp_test_dir.is_dir():
        for rs in sorted(exp_test_dir.glob("*.rs")):
            for lit in strip_comments_and_extract_strings(rs.read_text(encoding="utf-8")):
                test_literals.append((f"tests/{rs.name}", lit))

    cjk_prod_count = sum(1 for _, v in exp_prod_literals if _CJK_CHAR_RE.search(v))
    retired_hits: list[str] = []
    review_example_prod_hits: list[str] = []
    ood_hits: list[str] = []
    corpus_overlaps: list[str] = []

    for fn, lit in all_workspace_prod_literals:
        norm = lit.strip().lower()
        if not norm:
            continue
        if _sha256_lower(norm) in RETIRED_ADHOC_LITERAL_SHA256:
            retired_hits.append(f"{fn}:<retired_hash={_sha256_lower(norm)[:12]}>")
        for cand in _expand_candidates(norm):
            ch = _sha256_lower(cand)
            if ch in RETIRED_ADHOC_LITERAL_SHA256:
                tag = f"{fn}:<retired_hash={ch[:12]}>"
                if tag not in retired_hits:
                    retired_hits.append(tag)
            if ch in FORBIDDEN_REVIEW_EXAMPLE_PROD_SHA256:
                rtag = f"{fn}:<review_example_hash={ch[:12]}>"
                if rtag not in review_example_prod_hits:
                    review_example_prod_hits.append(rtag)

    ood_exempt_files = {"search_summary.rs", "tests/utility_v3_review_regressions.rs"}
    for fn, lit in [*exp_prod_literals, *test_literals]:
        if fn in ood_exempt_files:
            continue
        norm = lit.strip().lower()
        if not norm:
            continue
        for cand in _expand_candidates(norm):
            h = _sha256_lower(cand)
            if h in FORBIDDEN_OOD_TOKEN_SHA256:
                ood_hits.append(f"{fn}:<ood_hash={h[:12]}>")

    corpus_texts = _load_blind_corpus_texts(repo_root)
    for fn, lit in exp_prod_literals:
        if any(lit.startswith(pref) for pref in _ALLOWED_OUTPUT_PREFIXES):
            continue
        low = lit.strip().lower()
        cjk_chars = len(_CJK_CHAR_RE.findall(low))
        en_words = len(_EN_WORD_RE.findall(low))
        if cjk_chars >= 5 or en_words >= 4:
            for cid, ctxt in corpus_texts:
                if low in ctxt:
                    corpus_overlaps.append(f"{fn} -> {cid} (len={len(low)})")
                    break

    passed = (
        cjk_prod_count <= MAX_PROD_CJK_STRING_LITERALS
        and not retired_hits
        and not review_example_prod_hits
        and not ood_hits
        and not corpus_overlaps
    )
    return {
        "passed": passed,
        "cjk_prod_literal_count": cjk_prod_count,
        "cjk_prod_literal_ceiling": MAX_PROD_CJK_STRING_LITERALS,
        "retired_adhoc_hits": retired_hits,
        "review_example_prod_hits": review_example_prod_hits,
        "ood_hash_hits": ood_hits,
        "blind_corpus_long_overlaps": corpus_overlaps,
    }


def run_self_test(repo_root: Path) -> None:
    clean = audit_repository(repo_root)
    if not clean["passed"]:
        raise AssertionError(f"Repository failed baseline leakage audit: {clean}")

    # Mutation 1: simulated blind-corpus long phrase leak must fail
    corpus = _load_blind_corpus_texts(repo_root)
    assert corpus, "expected blind_v3 corpus texts"
    sample_leak = next(txt[:10] for _, txt in corpus if len(_CJK_CHAR_RE.findall(txt[:10])) >= 6)
    mut_corpus = audit_repository(repo_root, extra_prod_literals=[("mutated.rs", sample_leak)])
    if mut_corpus["passed"] or not mut_corpus["blind_corpus_long_overlaps"]:
        raise AssertionError("Self-test failed: corpus overlap mutation was not caught")

    # Mutation 2: literal budget ceiling breach must fail
    padding = [("pad.rs", f"测试填充词{idx}") for idx in range(MAX_PROD_CJK_STRING_LITERALS + 5)]
    mut_budget = audit_repository(repo_root, extra_prod_literals=padding)
    if mut_budget["passed"]:
        raise AssertionError("Self-test failed: literal budget ceiling breach was not caught")

    # Mutation 3: retired OOD modality literal re-introduction must fail
    mut_retired = audit_repository(repo_root, extra_prod_literals=[("stance.rs", "换成")])
    if mut_retired["passed"] or not mut_retired["retired_adhoc_hits"]:
        raise AssertionError("Self-test failed: retired ad-hoc literal mutation was not caught")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Check rsvu-experience literal ceiling and corpus leakage.")
    ap.add_argument("--self-test", action="store_true", help="Run mutation self-checks in addition to repo audit.")
    args = ap.parse_args(argv)

    repo_root = Path(__file__).resolve().parent.parent.parent
    if args.self_test:
        run_self_test(repo_root)

    rep = audit_repository(repo_root)
    print(json.dumps(rep, ensure_ascii=False, indent=2))
    return 0 if rep["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
