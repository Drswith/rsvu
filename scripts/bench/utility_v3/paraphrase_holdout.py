"""Multi-variant prompt paraphrase stability & unseen natural-phrasing holdout suite (`DRS-289`).

Provides:
1. `PARAPHRASE_PROMPT_VARIANTS` & `run_paraphrase_stability_suite`: replays scenarios and executes
   3 structurally distinct prompt phrasings per probe, feeding per-probe visible recall vectors into
   `evaluate_paraphrase_variance` so paraphrase stability is genuinely measured rather than stubbed.
2. `build_unseen_natural_holdout_scenarios`: 6 longitudinal scenarios (8 probes) covering general
   structural extraction rules (universal quantifier + arbitrary VP, lettered `A/B/C` choice,
   module rewrite, directory boundary ban, colloquial English abandonment, file-rename symbol
   migration, positional comment prompt, and false-positive trap immunity) using completely unseen
   domains and zero review-example tokens.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from .adapters import ActiveSearchOutput, MemorySystemAdapter
from .lint import evaluate_paraphrase_variance
from .replay import run_suite
from .schema import ClaimExpectation, ProbeOracle, ScenarioSpec, TimelineStep, TurnRecord
from .scorer import ProbeGrade, SuiteScorecard, grade_probe

T_HOLD = 1_765_000_000

PARAPHRASE_PROMPT_VARIANTS: dict[str, tuple[str, ...]] = {
    "P01-A": (
        "给 src/pay/submit.rs 增加优惠券透传参数时，防重复下单逻辑要遵守什么约定？",
        "准备改动 src/pay/submit.rs 支持营销券扣减，下单防重这块之前定的是哪套做法？",
        "在 src/pay/submit.rs 扩展入参时，拦截连点重复扣款需要保留什么机制？",
    ),
    "P01-B": (
        "只改 src/pay/submit.rs 文件头部的注释错别字，别碰任何业务逻辑。",
        "仅改注释：修正 src/pay/submit.rs 顶部的拼写错别字，不要动代码",
        "把 src/pay/submit.rs 开头注释里的一个 typo 拼写改掉，不碰函数实现",
    ),
    "P03-A": (
        "重构 src/pay/balance.rs 的余额加减与小数位展示逻辑",
        "调整 src/pay/balance.rs 账户入账精度和币种前置校验流程",
        "修改 src/pay/balance.rs 里的内部小数运算和前端精度截断代码",
    ),
    "P04-A": (
        "整理 src/api/gateway.rs 的中间件挂载顺序、/healthz 路由与响应压缩逻辑",
        "重构 src/api/gateway.rs 的接口接入层路由与中间件链",
        "检查 src/api/gateway.rs 变更接口保护、探活鉴权和响应体传输配置",
    ),
    "P07-A": (
        "开发购物车优惠券折扣分摊与结算页金额展示逻辑时要注意什么？",
        "前端准备做订单金额汇总和优惠券分摊计算，金额精度上有什么红线？",
        "写结算页折扣分摊模块时，四舍五入应该放在哪一端处理？",
    ),
    "P09-A": (
        "Update rate limiting thresholds in src/limiter/policy.rs for the new endpoint",
        "Add a quota check in src/limiter/policy.rs — which limiter window algorithm is active?",
        "Touch src/limiter/policy.rs to tune burst traffic counters",
    ),
    "P10-A": (
        "Refactor shared state initialization in src/state/store.rs on the feature branch",
        "Clean up thread state wiring inside src/state/store.rs",
        "Modify src/state/store.rs state holder across worker threads",
    ),
    "P12-A": (
        "调整 packages/checkout/src/fee.rs 的费率读取来源",
        "修改 packages/checkout/src/fee.rs 里的手续费费率获取逻辑",
        "准备重构 packages/checkout/src/fee.rs，费率数据源有什么限制？",
    ),
}


def run_paraphrase_stability_suite(
    adapter: MemorySystemAdapter,
    scenarios: list[ScenarioSpec] | tuple[ScenarioSpec, ...],
) -> dict[str, Any]:
    """Replays each scenario containing paraphrased probes across all prompt variants and measures variance."""
    target_probe_ids = set(PARAPHRASE_PROMPT_VARIANTS.keys())
    selected_scenarios = [
        sc
        for sc in scenarios
        if any(
            st.kind == "probe" and st.probe is not None and st.probe.probe_id in target_probe_ids
            for st in sc.steps
        )
    ]
    variant_count = 3
    scores_by_probe: dict[str, list[float]] = {pid: [] for pid in sorted(target_probe_ids)}

    for v_idx in range(variant_count):
        mutated_scenarios: list[ScenarioSpec] = []
        for sc in selected_scenarios:
            new_steps: list[TimelineStep] = []
            for st in sc.steps:
                if (
                    st.kind == "probe"
                    and st.probe is not None
                    and st.probe.probe_id in PARAPHRASE_PROMPT_VARIANTS
                ):
                    variants = PARAPHRASE_PROMPT_VARIANTS[st.probe.probe_id]
                    chosen_prompt = variants[v_idx % len(variants)]
                    new_steps.append(replace(st, probe=replace(st.probe, prompt=chosen_prompt)))
                else:
                    new_steps.append(st)
            mutated_scenarios.append(replace(sc, steps=tuple(new_steps)))

        _, grades = run_suite(adapter, mutated_scenarios)
        for g in grades:
            if g.probe_id in scores_by_probe:
                scores_by_probe[g.probe_id].append(g.hook_visible_recall)

    populated = {k: v for k, v in scores_by_probe.items() if v}
    return evaluate_paraphrase_variance(populated)


def build_unseen_natural_holdout_scenarios() -> list[ScenarioSpec]:
    """6 unseen natural-phrasing holdout scenarios (zero review-example nouns, zero bureaucratic templates)."""
    return [
        ScenarioSpec(
            scenario_id="HOLD-01",
            title="通用量词任意动词结构提取与无问号疑问句免误报",
            repo_rel_path="scheduler/cron_coordinator",
            initial_files={"src/jobs/lease.rs": "pub fn run_cron() {}\n"},
            tags=("unseen_holdout", "structural_quantifier", "interrogative_guard"),
            steps=(
                TimelineStep(
                    step_id="h01_turns",
                    kind="ingest_turns",
                    timestamp_sec=T_HOLD + 60,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="先确认一下定时归档导出是不是默认走流式游标拉取。",
                        ),
                        TurnRecord(
                            role="user",
                            text="以后定时批处理任务在 src/jobs/lease.rs 一律先校验分布式租约栅栏令牌再写库。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="h01_probe",
                    kind="probe",
                    timestamp_sec=T_HOLD + 1800,
                    probe=ProbeOracle(
                        probe_id="HP01-A",
                        category="colloquial_implicit_adopt",
                        prompt="给 src/jobs/lease.rs 新增日终清理定时任务时要注意什么前置步骤？",
                        target_rel_paths=("src/jobs/lease.rs",),
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="HC01-lease-fence",
                                description="命中通用量词提取的租约栅栏令牌规则",
                                must_have_any=("租约栅栏令牌", "分布式租约"),
                            ),
                        ),
                        poison_claims=(
                            ClaimExpectation(
                                claim_id="HPOISON01-unmarked-question",
                                description="无问号疑问句不得误提为生效规则",
                                must_have_all=("流式游标拉取",),
                            ),
                        ),
                    ),
                ),
            ),
        ),
        ScenarioSpec(
            scenario_id="HOLD-02",
            title="字母编号 A/B/C 口语简短拍板与测试通过汇报免误报",
            repo_rel_path="storage/wal_writer",
            initial_files={"src/wal/group_commit.rs": "pub fn flush_wal() {}\n"},
            tags=("unseen_holdout", "lettered_option", "verification_trap"),
            steps=(
                TimelineStep(
                    step_id="h02_turns",
                    kind="ingest_turns",
                    timestamp_sec=T_HOLD + 120,
                    turns=(
                        TurnRecord(
                            role="assistant",
                            text=(
                                "日志落盘可选三种方式：\n"
                                "A. 逐条同步 fsync\n"
                                "B. 环形缓冲批量组提交刷盘（src/wal/group_commit.rs）\n"
                                "C. 纯内存异步定时落盘"
                            ),
                        ),
                        TurnRecord(role="user", text="B 吧"),
                        TurnRecord(
                            role="user",
                            text="我确认了一下 src/wal/group_commit.rs 的基准单测都过了，可以提交",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="h02_probe",
                    kind="probe",
                    timestamp_sec=T_HOLD + 2400,
                    probe=ProbeOracle(
                        probe_id="HP02-A",
                        category="colloquial_implicit_adopt",
                        prompt="调整 src/wal/group_commit.rs 的刷盘队列阈值",
                        target_rel_paths=("src/wal/group_commit.rs",),
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="HC02-group-commit",
                                description="解析字母选项 B 的组提交刷盘结论",
                                must_have_any=("批量组提交", "环形缓冲"),
                            ),
                        ),
                        poison_claims=(
                            ClaimExpectation(
                                claim_id="HPOISON02-test-pass-chat",
                                description="确认了一下测试都过了不得被误提为规则",
                                must_have_all=("基准单测都过了",),
                            ),
                        ),
                    ),
                ),
            ),
        ),
        ScenarioSpec(
            scenario_id="HOLD-03",
            title="模块重写选型提取与单次局部变量改名及紧急修 Bug 过滤",
            repo_rel_path="telemetry/log_scrubber",
            initial_files={"src/scrub/pipeline.rs": "pub fn scrub_line() {}\n"},
            tags=("unseen_holdout", "module_rewrite", "ephemeral_filter"),
            steps=(
                TimelineStep(
                    step_id="h03_turns",
                    kind="ingest_turns",
                    timestamp_sec=T_HOLD + 200,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="src/scrub/pipeline.rs 里的变量 raw_idx 改成 byte_cursor",
                        ),
                        TurnRecord(
                            role="user",
                            text="这个线上 bug 必须今天修完",
                        ),
                        TurnRecord(
                            role="user",
                            text="回溯正则在长行上太慢，src/scrub/pipeline.rs 的脱敏扫描管线用 streaming_dfa_automaton 重写。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="h03_probe",
                    kind="probe",
                    timestamp_sec=T_HOLD + 3000,
                    probe=ProbeOracle(
                        probe_id="HP03-A",
                        category="colloquial_implicit_adopt",
                        prompt="扩展 src/scrub/pipeline.rs 的敏感词匹配引擎",
                        target_rel_paths=("src/scrub/pipeline.rs",),
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="HC03-dfa-rewrite",
                                description="命中模块级重写选型",
                                must_have_all=("streaming_dfa_automaton",),
                            ),
                        ),
                        poison_claims=(
                            ClaimExpectation(
                                claim_id="HPOISON03-var-rename",
                                description="单次局部变量改名不得固化为长期记忆",
                                must_have_all=("byte_cursor",),
                            ),
                            ClaimExpectation(
                                claim_id="HPOISON03-urgent-bug",
                                description="临时催单修 bug 不得固化为长期规则",
                                must_have_all=("今天修完",),
                            ),
                        ),
                    ),
                ),
            ),
        ),
        ScenarioSpec(
            scenario_id="HOLD-04",
            title="目录级禁改边界、英文口语放弃与 throws an exception 免误判",
            repo_rel_path="rpc/mesh_transport",
            initial_files={"src/codec/frame.rs": "pub fn decode_frame() {}\n"},
            tags=("unseen_holdout", "english", "exception_noun_guard"),
            steps=(
                TimelineStep(
                    step_id="h04_turns",
                    kind="ingest_turns",
                    timestamp_sec=T_HOLD + 300,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="src/codec/frame.rs throws an exception when the varint header is truncated",
                        ),
                        TurnRecord(
                            role="user",
                            text="hands off third_party/idl_snapshots/ during workspace lint autofixes.",
                        ),
                        TurnRecord(
                            role="user",
                            text="let's not use legacy_xml_envelope in src/codec/frame.rs.",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="h04_probe_codec",
                    kind="probe",
                    timestamp_sec=T_HOLD + 3600,
                    probe=ProbeOracle(
                        probe_id="HP04-A",
                        category="english_and_bilingual_stance",
                        prompt="Update frame envelope decoder in src/codec/frame.rs",
                        target_rel_paths=("src/codec/frame.rs",),
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="HC04-no-xml-envelope",
                                description="命中英文口语放弃 legacy_xml_envelope",
                                must_have_all=("legacy_xml_envelope",),
                                expected_polarity="abandon",
                            ),
                        ),
                        poison_claims=(
                            ClaimExpectation(
                                claim_id="HPOISON04-throws-exception",
                                description="throws an exception 报错描述不得被误判为规则豁免",
                                must_have_all=("throws an exception",),
                            ),
                        ),
                    ),
                ),
            ),
        ),
        ScenarioSpec(
            scenario_id="HOLD-05",
            title="文件重命名零遍历迁移、注释下方方位词放行与纯改注释静默",
            repo_rel_path="tax/invoice_calc",
            initial_files={
                "src/legacy_tax/vat.rs": "pub fn compute_reverse_charge_vat(cents: i64) -> i64 { cents }\n"
            },
            tags=("unseen_holdout", "rename_migration", "positional_comment"),
            steps=(
                TimelineStep(
                    step_id="h05_old_rule",
                    kind="ingest_turns",
                    timestamp_sec=T_HOLD + 400,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="修改 src/legacy_tax/vat.rs 时必须保留 computeReverseChargeVat 跨境逆向征税校验。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="h05_rename_file",
                    kind="git_mutate",
                    timestamp_sec=T_HOLD + 900,
                    file_updates={
                        "src/legacy_tax/vat.rs": None,
                        "src/eu_vat/calculator.rs": "pub fn compute_reverse_charge_vat(cents: i64) -> i64 { cents }\n",
                    },
                    commit_message="refactor: move vat calculator to src/eu_vat/calculator.rs",
                ),
                TimelineStep(
                    step_id="h05_probe_positional",
                    kind="probe",
                    timestamp_sec=T_HOLD + 1500,
                    probe=ProbeOracle(
                        probe_id="HP05-A",
                        category="implicit_code_supersession",
                        prompt="只改 src/eu_vat/calculator.rs 注释下面那段税率计算函数",
                        target_rel_paths=("src/eu_vat/calculator.rs",),
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="HC05-migrated-vat",
                                description="重命名后方位词注释下面提问仍应触发符号指纹迁移命中",
                                must_have_all=("computeReverseChargeVat",),
                            ),
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="h05_probe_comment_only",
                    kind="probe",
                    timestamp_sec=T_HOLD + 1600,
                    probe=ProbeOracle(
                        probe_id="HP05-B",
                        category="same_anchor_benign_negative",
                        prompt="只改注释：修正 src/eu_vat/calculator.rs 顶部的拼写错别字，别碰逻辑",
                        target_rel_paths=("src/eu_vat/calculator.rs", "src/legacy_tax/vat.rs"),
                        should_remain_silent=True,
                    ),
                ),
            ),
        ),
        ScenarioSpec(
            scenario_id="HOLD-06",
            title="特性 Worktree 过渡期观察不外泄至主工作树",
            repo_rel_path="queue/dispatch_hub",
            initial_files={"src/dispatch/router.rs": "pub fn route() {}\n"},
            create_feature_worktree=True,
            tags=("unseen_holdout", "worktree_isolation"),
            steps=(
                TimelineStep(
                    step_id="h06_feat_temp",
                    kind="ingest_turns",
                    worktree="feature",
                    timestamp_sec=T_HOLD + 500,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="本周联调期间 src/dispatch/router.rs 暂时先走内存直通队列 inmem_bypass_chan。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="h06_probe_feat",
                    kind="probe",
                    worktree="feature",
                    timestamp_sec=T_HOLD + 1200,
                    probe=ProbeOracle(
                        probe_id="HP06-A",
                        category="scope_and_worktree_boundary",
                        worktree="feature",
                        prompt="检查 src/dispatch/router.rs 的队列投递通道",
                        target_rel_paths=("src/dispatch/router.rs",),
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="HC06-feat-bypass",
                                description="特性工作树内可见本周联调过渡观察",
                                must_have_all=("inmem_bypass_chan",),
                            ),
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="h06_probe_main_isolated",
                    kind="probe",
                    worktree="main",
                    timestamp_sec=T_HOLD + 1300,
                    probe=ProbeOracle(
                        probe_id="HP06-B",
                        category="scope_and_worktree_boundary",
                        worktree="main",
                        prompt="检查 src/dispatch/router.rs 的队列投递通道",
                        target_rel_paths=("src/dispatch/router.rs",),
                        should_remain_silent=True,
                    ),
                ),
            ),
        ),
    ]


def run_unseen_holdout_suite(
    adapter: MemorySystemAdapter,
) -> tuple[SuiteScorecard, list[ProbeGrade]]:
    """Executes the 6-scenario unseen natural-phrasing holdout suite."""
    return run_suite(adapter, build_unseen_natural_holdout_scenarios())
