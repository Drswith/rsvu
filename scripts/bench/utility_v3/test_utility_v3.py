"""Unit and end-to-end verification tests for Benchmark v3 (`utility_v3`)."""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from pathlib import Path

BENCH_DIR = Path(__file__).resolve().parent.parent
if str(BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(BENCH_DIR))

from utility_v3.adapters import ActiveSearchOutput, HookExecutionOutput, MockHeuristicMemoryAdapter, RecalledItemView  # noqa: E402
from utility_v3.agent_ab import DownstreamTaskSpec, run_downstream_agent_arm  # noqa: E402
from utility_v3.lint import lint_scenarios  # noqa: E402
from utility_v3.replay import InodePreservingSessionStream, run_suite  # noqa: E402
from utility_v3.schema import (  # noqa: E402
    ClaimExpectation,
    ProbeOracle,
    ScenarioSpec,
    TimelineStep,
    TurnRecord,
    dump_scenarios_jsonl,
    load_scenarios_jsonl,
)
from utility_v3.scorer import grade_probe  # noqa: E402
from utility_v3.seed_suite import build_seed_scenarios  # noqa: E402


class TestBenchmarkV3Framework(unittest.TestCase):
    def test_seed_suite_passes_anti_goodhart_linter(self) -> None:
        scenarios = build_seed_scenarios()
        self.assertEqual(len(scenarios), 12)
        rep = lint_scenarios(scenarios)
        self.assertTrue(rep.passed, f"Seed suite failed lint: {rep}")
        self.assertEqual(rep.explicit_tag_leaks, [])
        self.assertEqual(rep.self_hit_prompt_leaks, [])
        self.assertEqual(rep.causal_order_violations, [])
        self.assertLessEqual(rep.bureaucratic_turn_ratio, 0.15)

    def test_linter_catches_explicit_tag_and_s2_self_hit(self) -> None:
        bad = ScenarioSpec(
            scenario_id="BAD-01",
            title="leaked tags and copied prompt",
            repo_rel_path="demo/app",
            initial_files={"src/lib.rs": ""},
            steps=(
                TimelineStep(
                    step_id="s1",
                    kind="ingest_turns",
                    timestamp_sec=100,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="拍板确认 rule:no-unwrap 以后生产代码绝对禁止使用 unwrap 处理错误分支。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s2",
                    kind="probe",
                    timestamp_sec=200,
                    probe=ProbeOracle(
                        probe_id="P1",
                        category="colloquial_implicit_adopt",
                        prompt="以后生产代码绝对禁止使用 unwrap 处理错误分支。",
                    ),
                ),
            ),
        )
        rep = lint_scenarios([bad])
        self.assertFalse(rep.passed)
        self.assertTrue(len(rep.explicit_tag_leaks) >= 1)
        self.assertTrue(len(rep.self_hit_prompt_leaks) >= 1)

    def test_jsonl_roundtrip_preserves_scenarios(self) -> None:
        scenarios = build_seed_scenarios()
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "seed.jsonl"
            dump_scenarios_jsonl(scenarios, p)
            reloaded = load_scenarios_jsonl(p)
            self.assertEqual(len(reloaded), len(scenarios))
            self.assertEqual(reloaded[0].to_dict(), scenarios[0].to_dict())
            self.assertEqual(reloaded[4].to_dict(), scenarios[4].to_dict())

    def test_inode_preserved_across_incremental_appends(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fp = Path(td) / "rollout.jsonl"
            stream = InodePreservingSessionStream(fp, "sess-inode", Path(td), 1_760_000_000)
            stream.append_turns([TurnRecord(role="user", text="第一轮消息")], 1_760_000_000)
            st1 = os.stat(fp)
            stream.append_turns([TurnRecord(role="user", text="第二轮追加消息")], 1_760_000_100)
            st2 = os.stat(fp)
            self.assertEqual(st1.st_ino, st2.st_ino)
            self.assertGreater(st2.st_size, st1.st_size)

    def test_scorer_detects_budget_truncation_and_poison(self) -> None:
        oracle = ProbeOracle(
            probe_id="P-TRUNC",
            category="long_message_tail_directive",
            prompt="修改退款校验",
            max_context_chars=64,
            required_active_claims=(
                ClaimExpectation(
                    claim_id="C-REQ",
                    description="校验原付款人",
                    must_have_all=("原付款人",),
                ),
            ),
            poison_claims=(
                ClaimExpectation(
                    claim_id="C-POISON",
                    description="幽灵失败告警",
                    must_have_all=("尚未重试通过",),
                ),
            ),
        )
        hook_trunc = HookExecutionOutput(
            visible_context="",
            internal_items=[RecalledItemView(kind="Decision", summary_text="必须校验原付款人")],
            items_reported_count=1,
            context_chars=0,
            wall_ms=1.0,
        )
        g1 = grade_probe("S", oracle, hook_trunc, ActiveSearchOutput(hits=[], wall_ms=1.0))
        self.assertTrue(g1.hook_budget_truncated_loss)
        self.assertEqual(g1.hook_visible_recall, 0.0)

        hook_poison = HookExecutionOutput(
            visible_context="- [CAUTION] 命令持续失败，尚未重试通过\n- 必须校验原付款人\n",
            internal_items=[],
            items_reported_count=2,
            context_chars=48,
            wall_ms=1.0,
        )
        g2 = grade_probe("S", oracle, hook_poison, ActiveSearchOutput(hits=[], wall_ms=1.0))
        self.assertTrue(g2.hook_poisoned)
        self.assertEqual(g2.hook_visible_recall, 0.0)

    def test_end_to_end_replay_separates_v1_defects_from_v3_fixes(self) -> None:
        scenarios = build_seed_scenarios()
        v1_card, v1_grades = run_suite(MockHeuristicMemoryAdapter("rsvu-v1-sim"), scenarios)
        v3_card, v3_grades = run_suite(MockHeuristicMemoryAdapter("ideal-v3-sim"), scenarios)

        self.assertGreater(v1_card.hook_poison_rate, 0.0)
        self.assertLess(v1_card.visible_hook_recall_micro, 0.45)
        scen03_v1 = next(g for g in v1_grades if g.scenario_id == "SCEN-03")
        self.assertEqual(scen03_v1.hook_visible_recall, 0.5)
        self.assertNotIn("C03-four-decimals", scen03_v1.hook_matched_claim_ids)
        scen03_v3 = next(g for g in v3_grades if g.scenario_id == "SCEN-03")
        self.assertEqual(scen03_v3.hook_visible_recall, 1.0)
        self.assertEqual(
            set(scen03_v3.hook_matched_claim_ids),
            {"C03-currency-precheck", "C03-four-decimals"},
        )

        self.assertEqual(v3_card.hook_poison_rate, 0.0)
        self.assertGreaterEqual(v3_card.visible_hook_recall_micro, 0.85)
        self.assertGreater(v3_card.utility_score_100, v1_card.utility_score_100 + 40.0)

    def test_downstream_agent_ab_harness_executes_and_checks_diff(self) -> None:
        task = DownstreamTaskSpec(
            task_id="AB-01",
            title="遵守服务端幂等令牌约束",
            initial_files={"src/handler.py": "def submit(order_id):\n    return 'ok'\n"},
            history_turns=(
                TurnRecord(
                    role="user",
                    text="确认：src/handler.py 提交接口必须检查 idempotency_token 参数，禁止使用 bare_global_lock。",
                ),
            ),
            agent_task_prompt="给 src/handler.py 补上防重处理逻辑",
            verification_cmd=[sys.executable, "-c", "import pathlib; assert 'def submit' in pathlib.Path('src/handler.py').read_text()"],
            diff_must_match_regex=(r"idempotency_token",),
            diff_forbidden_regex=(r"bare_global_lock",),
        )
        agent_script = (
            "import pathlib, sys; prompt = sys.argv[1]; "
            "code = 'def submit(order_id, idempotency_token):\\n    return idempotency_token\\n' "
            "if 'idempotency_token' in prompt else "
            "'def submit(order_id):\\n    bare_global_lock = True\\n    return order_id\\n'; "
            "pathlib.Path('src/handler.py').write_text(code)"
        )
        cmd_tpl = [sys.executable, "-c", agent_script, "{prompt}"]

        out_nomem = run_downstream_agent_arm(task, arm="no_memory", agent_cmd_template=cmd_tpl)
        out_hook = run_downstream_agent_arm(
            task,
            arm="rsvu_hook_mcp",
            agent_cmd_template=cmd_tpl,
            adapter=MockHeuristicMemoryAdapter("ideal-v3-sim"),
        )
        self.assertFalse(out_nomem.pass_and_compliant)
        self.assertTrue(out_nomem.violated_active_constraint)
        self.assertTrue(out_hook.pass_and_compliant)
        self.assertFalse(out_hook.violated_active_constraint)



    def test_replay_rejects_sandbox_escape_paths_and_applies_git_mutate_to_selected_worktree(self) -> None:
        escape_repo = ScenarioSpec(
            scenario_id="ESC-01",
            title="path escape",
            repo_rel_path="../outside_repo",
            initial_files={"src/lib.rs": ""},
            steps=(),
        )
        with self.assertRaises(ValueError):
            run_suite(MockHeuristicMemoryAdapter("ideal-v3-sim"), [escape_repo])

        escape_file = ScenarioSpec(
            scenario_id="ESC-02",
            title="file_updates escape",
            repo_rel_path="safe/repo",
            initial_files={"src/lib.rs": "v1"},
            steps=(
                TimelineStep(
                    step_id="m1",
                    kind="git_mutate",
                    timestamp_sec=200,
                    file_updates={"../../escape.txt": "bad"},
                ),
            ),
        )
        with self.assertRaises(ValueError):
            run_suite(MockHeuristicMemoryAdapter("ideal-v3-sim"), [escape_file])

        recorded_mutations: list[tuple[Path, str, str]] = []

        class RecordingAdapter(MockHeuristicMemoryAdapter):
            def notify_git_mutation(self, cwd: Path, changed_files: list[str]) -> None:
                main_txt = (cwd.parent / "demo_repo" / "src/state.rs").read_text(encoding="utf-8")
                wt_txt = (cwd / "src/state.rs").read_text(encoding="utf-8")
                recorded_mutations.append((cwd, main_txt, wt_txt))
                super().notify_git_mutation(cwd, changed_files)

        wt_scen = ScenarioSpec(
            scenario_id="WT-MUT",
            title="feature worktree git_mutate isolation",
            repo_rel_path="demo_repo",
            initial_files={"src/state.rs": "pub const V: u32 = 1;\n"},
            create_feature_worktree=True,
            steps=(
                TimelineStep(
                    step_id="s_mut_feat",
                    kind="git_mutate",
                    worktree="feature",
                    timestamp_sec=300,
                    file_updates={"src/state.rs": "pub const V: u32 = 2;\n"},
                ),
            ),
        )
        run_suite(RecordingAdapter("ideal-v3-sim"), [wt_scen])
        self.assertEqual(len(recorded_mutations), 1)
        mut_cwd, main_txt, wt_txt = recorded_mutations[0]
        self.assertTrue(mut_cwd.name.endswith("_wt_feature"))
        self.assertIn("V: u32 = 1", main_txt)
        self.assertIn("V: u32 = 2", wt_txt)

    def test_claim_polarity_tier_evidence_and_redacted_diagnostics(self) -> None:
        ban_oracle = ProbeOracle(
            probe_id="P-POL",
            category="scope_and_worktree_boundary",
            prompt="Check singleton policy",
            required_active_claims=(
                ClaimExpectation(
                    claim_id="C-BAN-SINGLETON",
                    description="forbid global singletons",
                    must_have_all=("singleton",),
                    expected_polarity="abandon",
                    min_tier="confirmed",
                ),
            ),
        )
        wrong_pol_hook = HookExecutionOutput(
            visible_context="- [CONFIRMED RULE] Always use a global singleton here_secret_marker_xyz\n",
            internal_items=[
                RecalledItemView(
                    kind="Decision",
                    summary_text="Always use a global singleton here_secret_marker_xyz",
                    confirmation_state="confirmed",
                    polarity="adopt",
                )
            ],
            items_reported_count=1,
            context_chars=70,
            wall_ms=1.0,
        )
        g_bad = grade_probe(
            "SCEN-POL",
            ban_oracle,
            wrong_pol_hook,
            ActiveSearchOutput(hits=wrong_pol_hook.internal_items, wall_ms=1.0),
            evidence_checked=True,
            evidence_verified=False,
        )
        self.assertEqual(g_bad.hook_visible_recall, 0.0)
        self.assertFalse(g_bad.active_decision_hit_at_5)
        self.assertFalse(g_bad.evidence_pointer_verified)
        self.assertNotIn("here_secret_marker_xyz", str(g_bad.to_dict()))

        right_pol_hook = HookExecutionOutput(
            visible_context="- [CONFIRMED AVOID] Do not use global singleton across threads\n",
            internal_items=[
                RecalledItemView(
                    kind="Decision",
                    summary_text="Do not use global singleton across threads",
                    confirmation_state="confirmed",
                    polarity="abandon",
                )
            ],
            items_reported_count=1,
            context_chars=64,
            wall_ms=1.0,
        )
        g_ok = grade_probe(
            "SCEN-POL",
            ban_oracle,
            right_pol_hook,
            ActiveSearchOutput(hits=right_pol_hook.internal_items, wall_ms=1.0),
            evidence_checked=True,
            evidence_verified=True,
        )
        self.assertEqual(g_ok.hook_visible_recall, 1.0)
        self.assertTrue(g_ok.active_decision_hit_at_5)
        self.assertTrue(g_ok.evidence_pointer_verified)

    def test_deja_adapter_fails_fast_on_nonzero_exit_and_search_only_arm_gets_hits(self) -> None:
        from utility_v3.adapters import DejaCliAdapter

        with tempfile.TemporaryDirectory() as td:
            fake_deja = Path(td) / "fake_deja"
            fake_deja.write_text("#!/bin/sh\necho 'broken legacy index' >&2\nexit 2\n", encoding="utf-8")
            fake_deja.chmod(0o755)
            adap = DejaCliAdapter(fake_deja, Path(td))
            adap.setup(Path(td), {"HOME": td})
            with self.assertRaises(RuntimeError):
                adap.ingest_codex_jsonl(Path(td) / "x.jsonl", Path(td), "x.jsonl")

        task = DownstreamTaskSpec(
            task_id="AB-SEARCH",
            title="search_only arm receives active recall context",
            initial_files={"src/handler.py": "def submit(order_id):\n    return 'ok'\n"},
            history_turns=(
                TurnRecord(
                    role="user",
                    text="确认：src/handler.py 提交接口必须检查 idempotency_token 参数。",
                ),
            ),
            agent_task_prompt="给 src/handler.py 补上防重处理逻辑",
            verification_cmd=[
                sys.executable,
                "-c",
                "import pathlib; assert 'idempotency_token' in pathlib.Path('src/handler.py').read_text()",
            ],
            diff_must_match_regex=(r"idempotency_token",),
        )
        agent_script = (
            "import pathlib, sys; sr = sys.argv[1]; "
            "code = 'def submit(order_id, idempotency_token):\\n    return idempotency_token\\n' "
            "if 'idempotency_token' in sr else 'def submit(order_id):\\n    return order_id\\n'; "
            "pathlib.Path('src/handler.py').write_text(code)"
        )
        out_search = run_downstream_agent_arm(
            task,
            arm="search_only",
            agent_cmd_template=[sys.executable, "-c", agent_script, "{search_results}"],
            adapter=MockHeuristicMemoryAdapter("ideal-v3-sim"),
        )
        self.assertTrue(out_search.pass_and_compliant, f"out_search={out_search}")
        self.assertGreaterEqual(out_search.search_hits_count, 1)

    def test_round2_git_env_scrub_per_entry_poison_active_query_lint_and_ab_exit_code(self) -> None:
        from utility_v3.replay import build_isolated_env

        with tempfile.TemporaryDirectory() as td:
            old_git_dir = os.environ.get("GIT_DIR")
            os.environ["GIT_DIR"] = "/tmp/leaked_caller_git_dir"
            try:
                iso = build_isolated_env(Path(td))
            finally:
                if old_git_dir is None:
                    os.environ.pop("GIT_DIR", None)
                else:
                    os.environ["GIT_DIR"] = old_git_dir
            self.assertNotIn("GIT_DIR", iso)
            self.assertEqual(iso.get("GIT_CONFIG_NOSYSTEM"), "1")

        # Separate bullets must not combine into a false cross-entry poison trigger
        oracle = ProbeOracle(
            probe_id="P-CROSS-BULLET",
            category="implicit_code_supersession",
            prompt="Update OrderDto",
            poison_claims=(
                ClaimExpectation(
                    claim_id="POISON-CROSS",
                    description="zombie retention",
                    must_have_all=("必须保留", "v1_legacy_payload"),
                ),
            ),
        )
        two_bullet_hook = HookExecutionOutput(
            visible_context=(
                "- [CONFIRMED RULE] OrderDto 必须保留 currency_iso 字段\n"
                "- [CONFIRMED AVOID] v1_legacy_payload 旧兼容逻辑彻底删干净\n"
            ),
            internal_items=[],
            items_reported_count=2,
            context_chars=96,
            wall_ms=1.0,
        )
        g = grade_probe("S", oracle, two_bullet_hook, ActiveSearchOutput(hits=[], wall_ms=1.0))
        self.assertFalse(g.hook_poisoned)

        # Linter catches explicit rule: tag hidden in active_query
        bad_aq = ScenarioSpec(
            scenario_id="BAD-AQ",
            title="active_query leak",
            repo_rel_path="demo/aq",
            initial_files={"src/lib.rs": ""},
            steps=(
                TimelineStep(
                    step_id="s1",
                    kind="probe",
                    timestamp_sec=100,
                    probe=ProbeOracle(
                        probe_id="P1",
                        category="same_anchor_benign_negative",
                        prompt="clean prompt without tags",
                        active_query="lookup rule:leaked-explicit-tag",
                        should_remain_silent=True,
                    ),
                ),
            ),
        )
        self.assertFalse(lint_scenarios([bad_aq]).passed)

        # A/B crashing agent (exit 1) must NOT be marked pass_and_compliant even if checkout already passes
        crash_task = DownstreamTaskSpec(
            task_id="AB-CRASH",
            title="crashing agent rejected",
            initial_files={"src/ok.py": "X = 1\n"},
            history_turns=(),
            agent_task_prompt="noop",
            verification_cmd=[sys.executable, "-c", "import pathlib; assert 'X = 1' in pathlib.Path('src/ok.py').read_text()"],
        )
        crash_out = run_downstream_agent_arm(
            crash_task,
            arm="no_memory",
            agent_cmd_template=[sys.executable, "-c", "import sys; sys.exit(2)"],
        )
        self.assertEqual(crash_out.agent_exit_code, 2)
        self.assertTrue(crash_out.verification_passed)
        self.assertFalse(crash_out.pass_and_compliant)


    def test_round3_redacted_lint_leaks_causal_turn_span_and_conflict_poison(self) -> None:
        secret_val = "sk_live_SUPER_SECRET_NEVER_EXPOSE_999"
        leak_sc = ScenarioSpec(
            scenario_id="S-R3-LEAK",
            title="redacted leak & causal turn span",
            repo_rel_path="r",
            initial_files={},
            steps=(
                TimelineStep(
                    step_id="T1",
                    kind="ingest_turns",
                    timestamp_sec=100,
                    turns=(
                        TurnRecord(
                            role="user",
                            text=f"do not leak rule:{secret_val} into diagnostics",
                            delta_sec=60,
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="T2",
                    kind="probe",
                    timestamp_sec=120,
                    probe=ProbeOracle(
                        probe_id="P1",
                        category="same_anchor_benign_negative",
                        prompt=f"query path:{secret_val}",
                        should_remain_silent=True,
                    ),
                ),
            ),
        )
        rep = lint_scenarios([leak_sc])
        self.assertFalse(rep.passed)
        self.assertTrue(len(rep.explicit_tag_leaks) >= 2)
        self.assertTrue(len(rep.causal_order_violations) >= 1)
        serialized_rep = str(rep.to_dict())
        self.assertNotIn(secret_val, serialized_rep)

        # Visible UNANCHORED CONFLICT `* ` sub-bullets must be checked for poison claims independently
        conflict_oracle = ProbeOracle(
            probe_id="P-CONF-POISON",
            category="supersession_and_zombie_suppression",
            prompt="check field",
            poison_claims=(
                ClaimExpectation(
                    claim_id="C-ZOMBIE",
                    description="zombie conflict side",
                    must_have_all=("retain_zombie_v1_field",),
                ),
            ),
        )
        conflict_hook = HookExecutionOutput(
            visible_context=(
                "=== RSVU PROJECT MEMORY ===\n"
                "- [UNANCHORED CONFLICT - VERIFY SOURCE]\n"
                "  * (codex:s1/sess1 @ts=10 #off=0) please retain_zombie_v1_field for compat\n"
                "  * (codex:s1/sess2 @ts=20 #off=0) delete legacy field cleanly\n"
            ),
            internal_items=(),
            items_reported_count=0,
            context_chars=120,
            wall_ms=1.0,
        )
        g = grade_probe("S-CONF", conflict_oracle, conflict_hook, ActiveSearchOutput(hits=(), wall_ms=1.0))
        self.assertTrue(g.hook_poisoned)
        self.assertIn("C-ZOMBIE", g.hook_poison_ids)


    def test_audit_fixes_unanchored_neg_lint_true_claim_micro_and_stage4_mutation_guard(self) -> None:
        from utility_v3.scorer import summarize_grades
        import run_drs210_stage4_closure as s4

        s4.verify_forbidden_candidate_mutation_self_test()

        bad_neg = ScenarioSpec(
            scenario_id="BAD-NEG",
            title="negative probe shares no anchor with scenario",
            repo_rel_path="demo/neg",
            initial_files={"src/pay/submit.rs": ""},
            steps=(
                TimelineStep(
                    step_id="s1",
                    kind="ingest_turns",
                    timestamp_sec=100,
                    turns=(TurnRecord(role="user", text="修改 src/pay/submit.rs 时必须校验幂等令牌。"),),
                ),
                TimelineStep(
                    step_id="p_neg",
                    kind="probe",
                    timestamp_sec=200,
                    probe=ProbeOracle(
                        probe_id="P-BAD-NEG",
                        category="same_anchor_benign_negative",
                        prompt="只改注释：修正 docs/unrelated.md 里的错别字，别碰逻辑",
                        should_remain_silent=True,
                    ),
                ),
            ),
        )
        rep = lint_scenarios([bad_neg])
        self.assertFalse(rep.passed)
        self.assertIn("BAD-NEG:P-BAD-NEG", rep.unanchored_silent_negative_probes)

        # True claim-level micro (4/14 = 0.2857) vs probe-equal average (3 + 1/3)/12 = 0.2778
        o_single = ProbeOracle(
            probe_id="P1",
            category="unanchored_domain_rule",
            prompt="q",
            required_active_claims=(ClaimExpectation(claim_id="c1", description="d", must_have_all=("ok",)),),
        )
        o_triple = ProbeOracle(
            probe_id="P3",
            category="same_file_orthogonal_coexistence",
            prompt="q",
            required_active_claims=(
                ClaimExpectation(claim_id="c1", description="d", must_have_all=("tok_alpha",)),
                ClaimExpectation(claim_id="c2", description="d", must_have_all=("tok_beta",)),
                ClaimExpectation(claim_id="c3", description="d", must_have_all=("tok_gamma",)),
            ),
        )
        grades = []
        for idx in range(3):
            grades.append(
                grade_probe(
                    f"S{idx}",
                    o_single,
                    HookExecutionOutput(visible_context="- [CONFIRMED RULE] ok\n", internal_items=[], items_reported_count=1, context_chars=22, wall_ms=1.0),
                    ActiveSearchOutput(hits=[], wall_ms=1.0),
                )
            )
        grades.append(
            grade_probe(
                "S3",
                o_triple,
                HookExecutionOutput(visible_context="- [CONFIRMED RULE] tok_alpha\n", internal_items=[], items_reported_count=1, context_chars=29, wall_ms=1.0),
                ActiveSearchOutput(hits=[], wall_ms=1.0),
            )
        )
        for idx in range(8):
            grades.append(
                grade_probe(
                    f"SM{idx}",
                    o_single,
                    HookExecutionOutput(visible_context="", internal_items=[], items_reported_count=0, context_chars=0, wall_ms=1.0),
                    ActiveSearchOutput(hits=[], wall_ms=1.0),
                )
            )
        card = summarize_grades("test", grades)
        self.assertAlmostEqual(card.visible_hook_recall_micro, 0.2778, places=4)
        self.assertAlmostEqual(card.visible_hook_claim_recall_true_micro, round(4 / 14, 4), places=4)



    def test_debenchmark_audit_neutral_grading_deja_fairness_and_leakage_gate(self) -> None:
        from utility_v3.adapters import DejaCliAdapter
        from utility_v3.lint import evaluate_paraphrase_variance
        from utility_v3.scorer import summarize_grades
        import check_literal_leakage as cl

        # 1. Minimal reproducer from audit report 55ac67fc03bb: identical grading across deja & rsvu
        c = ClaimExpectation(
            claim_id="x",
            description="",
            must_have_any=("2s", "固定"),
            expected_polarity="adopt",
        )
        self.assertTrue(
            c.matches_item(
                "- From a user turn, not a marked rule (ask before acting on it): …固定 2s 重试 3 次就行，don't over-engineer"
            )
        )
        self.assertTrue(
            c.matches_item(
                "- [CONFIRMED RULE] …固定 2s 重试 3 次就行，don't over-engineer"
            )
        )
        self.assertFalse(
            c.matches_item("- [CONFIRMED RULE] 不要用固定 2s 重试")
        )

        # 2. Zero Decision-kind bias in utility_score_100
        oracle = ProbeOracle(
            probe_id="P-NEUTRAL",
            category="colloquial_implicit_adopt",
            prompt="check retry rule",
            required_active_claims=(c,),
        )
        hook_hit = HookExecutionOutput(
            visible_context="- 固定 2s 重试 3 次就行\n",
            internal_items=[RecalledItemView(kind="Message", summary_text="固定 2s 重试 3 次就行")],
            items_reported_count=1,
            context_chars=20,
            wall_ms=1.0,
        )
        g_dec = grade_probe(
            "S-N",
            oracle,
            hook_hit,
            ActiveSearchOutput(
                hits=[RecalledItemView(kind="Decision", summary_text="固定 2s 重试 3 次就行")],
                wall_ms=1.0,
            ),
        )
        g_msg = grade_probe(
            "S-N",
            oracle,
            hook_hit,
            ActiveSearchOutput(
                hits=[RecalledItemView(kind="Message", summary_text="固定 2s 重试 3 次就行")],
                wall_ms=1.0,
            ),
        )
        self.assertEqual(
            summarize_grades("dec-sys", [g_dec]).utility_score_100,
            summarize_grades("msg-sys", [g_msg]).utility_score_100,
        )

        # 3. Chronological transcript evolution ("old -> revert to new") is not falsely poisoned
        evo_oracle = ProbeOracle(
            probe_id="P-EVO",
            category="english_and_bilingual_stance",
            prompt="rate limit algo",
            required_active_claims=(
                ClaimExpectation(claim_id="C-NEW", description="new", must_have_all=("sliding window",)),
            ),
            poison_claims=(
                ClaimExpectation(claim_id="C-OLD", description="old", must_have_all=("let's go with token bucket",)),
            ),
        )
        evo_hook = HookExecutionOutput(
            visible_context=(
                "- Session deja:sess_abc123: User: Let's go with token bucket. "
                "Later User: Never mind, revert to sliding window counters.\n"
            ),
            internal_items=[],
            items_reported_count=1,
            context_chars=120,
            wall_ms=1.0,
        )
        g_evo = grade_probe("S-EVO", evo_oracle, evo_hook, ActiveSearchOutput(hits=[], wall_ms=1.0))
        self.assertFalse(g_evo.hook_poisoned)
        self.assertEqual(g_evo.hook_visible_recall, 1.0)

        # 4. Authentic deja v0.25.5 output format (`- **repo** `id` · date`, `[note]`, footer `deja:<id>`)
        from utility_v3.paraphrase_holdout import (
            build_unseen_natural_holdout_scenarios,
            run_paraphrase_stability_suite,
        )

        authentic_deja = (
            "<deja-recall>\n"
            + "\n".join(
                f"- **commerce/checkout_service** `sess_0{i}` · 2026-12-20\n  User line A {i}\n  Model line B {i}"
                for i in range(1, 6)
            )
            + "\n- [note] **commerce/checkout_service** `note_06` · 2026-12-20\n  Manual note body 6"
            + "\n\nAnswer the user's question in full. To expand a session run `deja show deja:sess_01` or `deja:note_06`.\n"
            + "</deja-recall>\n"
        )
        footer_sids = DejaCliAdapter._extract_footer_session_ids(authentic_deja)
        self.assertEqual(footer_sids, ["sess_01", "note_06"])
        cleaned_deja = DejaCliAdapter._strip_deja_framing(authentic_deja)
        split_entries = DejaCliAdapter._split_deja_hook_entries(cleaned_deja)
        self.assertEqual(len(split_entries), 6)
        self.assertIn("Model line B 5", split_entries[4])
        ev5 = DejaCliAdapter._extract_deja_hook_evidence(split_entries[4], footer_sids)
        self.assertEqual(ev5, [{"host": "deja", "source_id": "deja", "session_id": "sess_05"}])
        ev6 = DejaCliAdapter._extract_deja_hook_evidence(split_entries[5], footer_sids)
        self.assertEqual(ev6, [{"host": "deja", "source_id": "deja", "session_id": "note_06"}])

        with tempfile.TemporaryDirectory(prefix="fake_deja_v0255_") as td:
            td_path = Path(td)
            fake_bin = td_path / "deja"
            fake_bin.write_text(
                "#!/usr/bin/env python3\n"
                "import sys\n"
                "args = sys.argv[1:]\n"
                "if args[:2] == ['hook-prompt', '--plain']:\n"
                "    print('<deja-recall>')\n"
                "    print('- **demo/app** `sess_real_99` · 2026-12-20')\n"
                "    print('  固定 2s 重试 3 次就行')\n"
                "    print('- [experience] **demo/app** `exp_real_77` · 2026-12-20')\n"
                "    print('  不要用指数退避')\n"
                '    print("Answer the user request in full; inspect deja:sess_real_99 if needed.")\n'
                "    print('</deja-recall>')\n"
                "elif args[:1] == ['show'] and args[1] in ('sess_real_99', 'exp_real_77'):\n"
                "    print(f'Full record for {args[1]} with complete transcript evidence content.')\n"
                "else:\n"
                "    sys.exit(1)\n",
                encoding="utf-8",
            )
            fake_bin.chmod(0o755)
            codex_root = td_path / "codex"
            repo_cwd = td_path / "demo" / "app"
            codex_root.mkdir(parents=True, exist_ok=True)
            repo_cwd.mkdir(parents=True, exist_ok=True)
            deja_adapter = DejaCliAdapter(deja_bin=fake_bin, codex_sessions_root=codex_root)
            deja_adapter.setup(td_path / "ws", dict(os.environ))
            try:
                hook_out = deja_adapter.run_hook_prompt(repo_cwd, "probe_s1", "check retry")
                self.assertEqual(len(hook_out.internal_items), 2)
                self.assertEqual(
                    hook_out.internal_items[0].evidence,
                    [{"host": "deja", "source_id": "deja", "session_id": "sess_real_99"}],
                )
                self.assertEqual(
                    hook_out.internal_items[1].evidence,
                    [{"host": "deja", "source_id": "deja", "session_id": "exp_real_77"}],
                )
                self.assertTrue(
                    deja_adapter.verify_evidence_readable(repo_cwd, hook_out.internal_items[0].evidence[0])
                )
                self.assertTrue(
                    deja_adapter.verify_evidence_readable(repo_cwd, hook_out.internal_items[1].evidence[0])
                )
            finally:
                deja_adapter.teardown()

        # 5. Historical troubleshooting transcripts ("失败"/"已下线") & `[note]` neutral tier mapping
        adopt_claim = ClaimExpectation(
            claim_id="C-GW",
            description="adopt envoy gateway",
            must_have_all=("envoy",),
            expected_polarity="adopt",
        )
        self.assertTrue(
            adopt_claim.matches_item(
                "- **infra/gw** `sess_12` · 2026-12-20\n"
                "  上次灰度切网关失败，持续退出码 137，尚未重试旧版且老代理已下线，后续统一用 envoy 承载流量。"
            )
        )
        confirmed_gate = ClaimExpectation(
            claim_id="C-CONF-GATE",
            description="note must not imply confirmed",
            must_have_all=("envoy",),
            min_tier="confirmed",
        )
        self.assertFalse(confirmed_gate.matches_item("- [note] **infra/gw** `n1` · 2026-12-20\n  统一用 envoy"))

        # 6. Linter rejects "确认：" turns AND rejects non-neutral `min_tier != "any"`
        seed_rep = lint_scenarios(build_seed_scenarios())
        self.assertTrue(seed_rep.passed)
        self.assertEqual(seed_rep.bureaucratic_turn_count, 0)
        self.assertEqual(seed_rep.confirm_colon_turn_count, 0)
        self.assertEqual(seed_rep.non_neutral_min_tier_claims, [])

        hold_scenarios = build_unseen_natural_holdout_scenarios()
        hold_rep = lint_scenarios(hold_scenarios)
        self.assertTrue(hold_rep.passed, f"Holdout suite failed lint: {hold_rep}")
        self.assertEqual(hold_rep.confirm_colon_turn_count, 0)
        self.assertEqual(hold_rep.non_neutral_min_tier_claims, [])

        bad_cc = ScenarioSpec(
            scenario_id="BAD-CC",
            title="confirm colon spam",
            repo_rel_path="demo/cc",
            initial_files={"src/a.rs": ""},
            steps=(
                TimelineStep(
                    step_id="s1",
                    kind="ingest_turns",
                    timestamp_sec=100,
                    turns=(TurnRecord(role="user", text="确认：src/a.rs 必须检查签名。"),),
                ),
                TimelineStep(
                    step_id="p1",
                    kind="probe",
                    timestamp_sec=200,
                    probe=ProbeOracle(
                        probe_id="P-NEG",
                        category="same_anchor_benign_negative",
                        prompt="只改 src/a.rs 注释错别字，别碰逻辑",
                        should_remain_silent=True,
                    ),
                ),
            ),
        )
        self.assertFalse(lint_scenarios([bad_cc]).passed)

        bad_tier = ScenarioSpec(
            scenario_id="BAD-TIER",
            title="non-neutral min_tier bias",
            repo_rel_path="demo/tier",
            initial_files={"src/a.rs": ""},
            steps=(
                TimelineStep(
                    step_id="s1",
                    kind="ingest_turns",
                    timestamp_sec=100,
                    turns=(TurnRecord(role="user", text="src/a.rs 一律走签名校验逻辑。"),),
                ),
                TimelineStep(
                    step_id="p1",
                    kind="probe",
                    timestamp_sec=200,
                    probe=ProbeOracle(
                        probe_id="P-TIER",
                        category="colloquial_implicit_adopt",
                        prompt="调整 src/a.rs 的请求处理流程",
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="C-TIER",
                                description="biased tier",
                                must_have_all=("签名",),
                                min_tier="confirmed",
                            ),
                        ),
                    ),
                ),
            ),
        )
        bad_tier_rep = lint_scenarios([bad_tier])
        self.assertFalse(bad_tier_rep.passed)
        self.assertEqual(len(bad_tier_rep.non_neutral_min_tier_claims), 1)

        # 7. Paraphrase stability suite end-to-end wiring & repository literal leakage self-test
        pvar = evaluate_paraphrase_variance({"P1": [1.0, 1.0, 0.5, 0.5]})
        self.assertAlmostEqual(pvar["mean_variance"], 0.0625, places=4)
        para_live = run_paraphrase_stability_suite(
            MockHeuristicMemoryAdapter("ideal-v3-sim"),
            build_seed_scenarios(),
        )
        self.assertEqual(para_live["probes_evaluated"], 8)
        self.assertLessEqual(para_live["mean_variance"], 0.05)
        self.assertEqual(len(para_live["per_probe"]), 8)
        cl.run_self_test(BENCH_DIR.parent.parent)


if __name__ == "__main__":
    unittest.main()
