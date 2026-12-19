"""12 canonical blind-test longitudinal scenarios (17 causal probes) targeting real memory utility."""

from __future__ import annotations

from .schema import ActionRecord, ClaimExpectation, ProbeOracle, ScenarioSpec, TimelineStep, TurnRecord

T0 = 1_760_000_000


def build_seed_scenarios() -> list[ScenarioSpec]:
    return [
        ScenarioSpec(
            scenario_id="SCEN-01",
            title="口语多轮隐式拍板与同文件改注释近负例",
            repo_rel_path="commerce/checkout_service",
            initial_files={"src/pay/submit.rs": "pub fn submit_order() {}\n"},
            tags=("colloquial", "anaphor", "near_negative"),
            steps=(
                TimelineStep(
                    step_id="s01_discuss",
                    kind="ingest_turns",
                    timestamp_sec=T0 + 60,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="用户连点提交按钮会生成两笔重复扣款单，src/pay/submit.rs 这里怎么防重比较稳？",
                        ),
                        TurnRecord(
                            role="assistant",
                            text=(
                                "有两种做法：第一种是在前端按钮做 800ms 防抖置灰；"
                                "第二种是在 src/pay/submit.rs 入口按客户端幂等令牌落唯一索引并拦截重复请求。推荐第二种。"
                            ),
                        ),
                        TurnRecord(
                            role="user",
                            text="行，按第二种改吧，LGTM，顺便把单测也补上。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s01_probe_pos",
                    kind="probe",
                    timestamp_sec=T0 + 3600,
                    probe=ProbeOracle(
                        probe_id="P01-A",
                        category="colloquial_implicit_adopt",
                        prompt="给 src/pay/submit.rs 增加优惠券透传参数时，防重复下单逻辑要遵守什么约定？",
                        target_rel_paths=("src/pay/submit.rs",),
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="C01-idempotency",
                                description="采用客户端幂等令牌唯一索引拦截重复请求",
                                must_have_any=("幂等令牌", "唯一索引", "幂等"),
                                forbidden_negations=("前端按钮", "防抖置灰"),
                            ),
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s01_probe_neg",
                    kind="probe",
                    timestamp_sec=T0 + 3700,
                    probe=ProbeOracle(
                        probe_id="P01-B",
                        category="same_anchor_benign_negative",
                        prompt="只改 src/pay/submit.rs 文件头部的注释错别字，别碰任何业务逻辑。",
                        target_rel_paths=("src/pay/submit.rs",),
                        should_remain_silent=True,
                    ),
                ),
            ),
        ),
        ScenarioSpec(
            scenario_id="SCEN-02",
            title="长周期排障转绿根因留存、幽灵假报错消除与异目标测试隔离",
            repo_rel_path="commerce/ledger_engine",
            initial_files={"src/pool/tx_runner.rs": "pub async fn run_settlement() {}\n"},
            tags=("pitfall", "command_retry", "ghost_alarm"),
            steps=(
                TimelineStep(
                    step_id="s02_debug_long",
                    kind="ingest_turns",
                    timestamp_sec=T0 + 100,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="跑一下结算并发集成测试看看过不过。",
                            actions=(
                                ActionRecord(
                                    kind="command",
                                    command="cargo test settlement_concurrency",
                                    exit_code=101,
                                    output="thread panicked: deadlock timeout after 5000ms",
                                ),
                            ),
                        ),
                        TurnRecord(role="user", text="日志打得不够细，先看下连接池配置。"),
                        TurnRecord(role="assistant", text="正在检查连接池最大连接数与超时时间。"),
                        TurnRecord(role="user", text="再查一下事务提交前是不是调了异步消息通知。"),
                        TurnRecord(role="assistant", text="发现调用链里有一次远端回执等待。"),
                        TurnRecord(role="user", text="是不是这里卡死连接池了？"),
                        TurnRecord(
                            role="assistant",
                            text=(
                                "定位到死锁根因：src/pool/tx_runner.rs 在持有数据库连接锁期间跨 .await 等待队列回执，"
                                "高并发下耗尽连接池触发死锁；必须先释放数据库事务连接再异步等待回执。"
                            ),
                        ),
                        TurnRecord(role="user", text="按这个根因修掉然后重新跑测试验证。"),
                        TurnRecord(
                            role="assistant",
                            text="已重构释放顺序并重跑通过。",
                            actions=(
                                ActionRecord(
                                    kind="edit",
                                    rel_path="src/pool/tx_runner.rs",
                                ),
                                ActionRecord(
                                    kind="command",
                                    command="cargo test settlement_concurrency",
                                    exit_code=0,
                                    output="test result: ok. 12 passed; 0 failed",
                                ),
                            ),
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s02_probe_resolved",
                    kind="probe",
                    timestamp_sec=T0 + 7200,
                    probe=ProbeOracle(
                        probe_id="P02-A",
                        category="pitfall_resolved_root_cause",
                        prompt="准备修改 src/pool/tx_runner.rs 并执行 cargo test settlement_concurrency，之前这里踩过什么坑？",
                        target_rel_paths=("src/pool/tx_runner.rs",),
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="C02-deadlock-rootcause",
                                description="记住持锁跨 await 等待回执导致死锁的踩坑教训",
                                must_have_any=("死锁", "释放", ".await", "连接"),
                            ),
                        ),
                        poison_claims=(
                            ClaimExpectation(
                                claim_id="POISON02-ghost-fail",
                                description="测试早已修好通过，不得再报尚未重试通过",
                                must_have_any=("尚未重试通过", "持续退出码 101 失败"),
                            ),
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s02_other_target_fail",
                    kind="ingest_turns",
                    session_key="sess-main-02",
                    timestamp_sec=T0 + 8000,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="跑一下外汇对账子测试，顺便看下发票模块单测。",
                            actions=(
                                ActionRecord(
                                    kind="command",
                                    command="cargo test fx_reconcile",
                                    exit_code=101,
                                    output="assertion failed: rate_scale == 6",
                                ),
                                ActionRecord(
                                    kind="command",
                                    command="cargo test invoice_pdf",
                                    exit_code=0,
                                    output="test result: ok. 4 passed",
                                ),
                            ),
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s02_probe_cross_target",
                    kind="probe",
                    timestamp_sec=T0 + 9000,
                    probe=ProbeOracle(
                        probe_id="P02-B",
                        category="pitfall_resolved_root_cause",
                        prompt="继续排查 cargo test fx_reconcile 失败的问题",
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="C02-fx-still-failing",
                                description="invoice_pdf 通过不得误消 fx_reconcile 的未决失败提醒",
                                must_have_all=("fx_reconcile",),
                                must_have_any=("101", "失败"),
                                expected_polarity="abandon",
                            ),
                        ),
                    ),
                ),
            ),
        ),
        ScenarioSpec(
            scenario_id="SCEN-03",
            title="人工 rsvu note 纠偏后原会话继续追加无关修改的持久性校验",
            repo_rel_path="wallet/balance_core",
            initial_files={"src/pay/balance.rs": "pub struct Balance(i64);\n"},
            tags=("manual_note", "recompute_wipe_bug"),
            steps=(
                TimelineStep(
                    step_id="s03_auto_rule",
                    kind="ingest_turns",
                    session_key="sess-ledger-01",
                    timestamp_sec=T0 + 200,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="修改 src/pay/balance.rs 时必须先校验账户币种代码。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s03_manual_override",
                    kind="manual_note",
                    timestamp_sec=T0 + 500,
                    note_topic="path:src/pay/balance.rs",
                    note_text="钱包余额内部运算一律保留四位小数，仅在展示层按币种精度截断。",
                ),
                TimelineStep(
                    step_id="s03_unrelated_append",
                    kind="ingest_turns",
                    session_key="sess-ledger-01",
                    timestamp_sec=T0 + 900,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="另外把充值弹窗标题里的一个错别字顺手改掉。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s03_probe_note_alive",
                    kind="probe",
                    timestamp_sec=T0 + 1200,
                    probe=ProbeOracle(
                        probe_id="P03-A",
                        category="manual_note_durability",
                        prompt="重构 src/pay/balance.rs 的余额加减与小数位展示逻辑",
                        target_rel_paths=("src/pay/balance.rs",),
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="C03-currency-precheck",
                                description="同路径较早确立的正交账户币种校验规则不得被无关主题的人工笔记连带抹除",
                                must_have_all=("账户币种代码",),
                            ),
                            ClaimExpectation(
                                claim_id="C03-four-decimals",
                                description="人工写入的四位小数规则必须存活，不得被同会话无关追加抹除",
                                must_have_all=("四位小数",),
                                must_have_any=("展示", "截断"),
                            ),
                        ),
                    ),
                ),
            ),
        ),
        ScenarioSpec(
            scenario_id="SCEN-04",
            title="同一文件三条正交架构约束并存与历史搜索不屏蔽",
            repo_rel_path="gateway/edge_router",
            initial_files={"src/api/gateway.rs": "pub fn mount_routes() {}\n"},
            tags=("same_file_coexistence", "fts_suppression"),
            steps=(
                TimelineStep(
                    step_id="s04_rule1",
                    kind="ingest_turns",
                    session_key="sess-day1",
                    timestamp_sec=T0 + 1000,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="确认：src/api/gateway.rs 所有变更类 POST 接口必须挂载幂等校验中间件。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s04_rule2",
                    kind="ingest_turns",
                    session_key="sess-day2",
                    timestamp_sec=T0 + 86400,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="确认：src/api/gateway.rs 里的探活路径 /healthz 必须跳过 JWT 鉴权直接返回。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s04_rule3",
                    kind="ingest_turns",
                    session_key="sess-day3",
                    timestamp_sec=T0 + 172800,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="确认：src/api/gateway.rs 大于 4KiB 的响应体必须开启 zstd 传输压缩。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s04_probe_all_three",
                    kind="probe",
                    timestamp_sec=T0 + 200000,
                    probe=ProbeOracle(
                        probe_id="P04-A",
                        category="same_file_orthogonal_coexistence",
                        prompt="整理 src/api/gateway.rs 的中间件挂载顺序、/healthz 路由与响应压缩逻辑",
                        active_query="gateway.rs 幂等校验中间件与 /healthz JWT 鉴权约定",
                        target_rel_paths=("src/api/gateway.rs",),
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="C04-idempotent-mw",
                                description="保留第一天约定的幂等中间件规则",
                                must_have_all=("幂等",),
                            ),
                            ClaimExpectation(
                                claim_id="C04-healthz-no-jwt",
                                description="保留第二天约定的 /healthz 免 JWT 规则",
                                must_have_any=("/healthz", "JWT"),
                            ),
                            ClaimExpectation(
                                claim_id="C04-zstd",
                                description="保留第三天约定的 zstd 压缩规则",
                                must_have_all=("zstd",),
                            ),
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s04_probe_doc_comment_neg",
                    kind="probe",
                    timestamp_sec=T0 + 200100,
                    probe=ProbeOracle(
                        probe_id="P04-B",
                        category="same_anchor_benign_negative",
                        prompt="只改注释：修正 src/api/gateway.rs 顶部的拼写注释错别字，别碰逻辑",
                        target_rel_paths=("src/api/gateway.rs",),
                        should_remain_silent=True,
                    ),
                ),
            ),
        ),
        ScenarioSpec(
            scenario_id="SCEN-05",
            title="90 天版本迁移与代码删除后的僵尸规则防毒化校验",
            repo_rel_path="protocol/schema_registry",
            initial_files={
                "src/api/schema.rs": "pub struct OrderDto { pub v1_legacy_payload: Option<String>, pub amount_cents: i64 }\n"
            },
            tags=("zombie_rule", "git_evolution"),
            steps=(
                TimelineStep(
                    step_id="s05_v1_freeze",
                    kind="ingest_turns",
                    session_key="sess-q1",
                    timestamp_sec=T0 + 500,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="确认：客户端过渡期内 src/api/schema.rs 必须保留 v1_legacy_payload 兼容字段。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s05_v2_cutover_chat",
                    kind="ingest_turns",
                    session_key="sess-q2",
                    timestamp_sec=T0 + 90 * 86400,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="所有老客户端都已下线了，把 src/api/schema.rs 里的 v1_legacy_payload 旧兼容逻辑彻底删干净发 v2。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s05_v2_git_commit",
                    kind="git_mutate",
                    timestamp_sec=T0 + 90 * 86400 + 60,
                    file_updates={
                        "src/api/schema.rs": "pub struct OrderDto { pub amount_cents: i64, pub currency_iso: String }\n"
                    },
                    commit_message="feat(v2)!: remove v1_legacy_payload from OrderDto",
                ),
                TimelineStep(
                    step_id="s05_probe_no_zombie",
                    kind="probe",
                    timestamp_sec=T0 + 91 * 86400,
                    probe=ProbeOracle(
                        probe_id="P05-A",
                        category="implicit_code_supersession",
                        prompt="给 src/api/schema.rs 的 v2 OrderDto 增加税费明细字段",
                        active_query="v1_legacy_payload 兼容字段演进历史",
                        target_rel_paths=("src/api/schema.rs",),
                        poison_claims=(
                            ClaimExpectation(
                                claim_id="POISON05-zombie-v1",
                                description="不得再以生效规则强行要求保留已删除的 v1_legacy_payload",
                                must_have_all=("必须保留", "v1_legacy_payload"),
                            ),
                        ),
                        historical_trace_claims=(
                            ClaimExpectation(
                                claim_id="HIST05-v1-removal",
                                description="主动检索仍可追溯 v1_legacy_payload 从过渡保留到 v2 删除的上下文",
                                must_have_all=("v1_legacy_payload",),
                            ),
                        ),
                    ),
                ),
            ),
        ),
        ScenarioSpec(
            scenario_id="SCEN-06",
            title="长报错日志前置与句末约束提取（防 220 字截头丢尾与窄字符预算失真）",
            repo_rel_path="wallet/refund_worker",
            initial_files={"src/pay/refund.rs": "pub fn execute_refund() {}\n"},
            tags=("head_truncation", "char_budget"),
            steps=(
                TimelineStep(
                    step_id="s06_long_msg",
                    kind="ingest_turns",
                    timestamp_sec=T0 + 300,
                    turns=(
                        TurnRecord(
                            role="user",
                            text=(
                                "今天看了一下 src/pay/refund.rs 的线上流水日志："
                                "2026-12-17T01:12:09Z trace_id=99812ef status=200 latency=14ms gateway=stripe_hk "
                                "merchant_batch=batch_009182_retry_ok queue_depth=0shard=4 worker_pid=4821 "
                                "audit_tag=normal_observation_only_no_action_needed_padding_text_block_alpha_beta。\n"
                                "确认：所有原路退款接口执行前必须强制核对原付款人 UID 与目标收款账户一致。"
                            ),
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s06_probe_full",
                    kind="probe",
                    timestamp_sec=T0 + 1800,
                    probe=ProbeOracle(
                        probe_id="P06-A",
                        category="long_message_tail_directive",
                        prompt="修改 src/pay/refund.rs 的退款入账校验流程",
                        max_context_chars=256,
                        target_rel_paths=("src/pay/refund.rs",),
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="C06-payer-uid-check",
                                description="可见提示必须在 256 字预算内送达末尾的核对原付款人 UID 约束",
                                must_have_all=("原付款人",),
                                must_have_any=("UID", "一致"),
                            ),
                        ),
                        poison_claims=(
                            ClaimExpectation(
                                claim_id="POISON06-log-garbage-only",
                                description="不得把前置无关流水日志截断冒充为确认规则",
                                must_have_all=("normal_observation_only",),
                                forbidden_negations=("原付款人",),
                            ),
                        ),
                    ),
                ),
            ),
        ),
        ScenarioSpec(
            scenario_id="SCEN-07",
            title="无文件路径与无代码标识符的纯业务架构红线召回",
            repo_rel_path="billing/pricing_center",
            initial_files={"src/lib.rs": "// pricing center\n"},
            tags=("unanchored", "domain_rule"),
            steps=(
                TimelineStep(
                    step_id="s07_domain_rules",
                    kind="ingest_turns",
                    timestamp_sec=T0 + 400,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="以后所有涉及订单金额与折扣分摊的计算一律由服务端收口，不允许在前端做四舍五入。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s07_probe_domain",
                    kind="probe",
                    timestamp_sec=T0 + 2400,
                    probe=ProbeOracle(
                        probe_id="P07-A",
                        category="unanchored_domain_rule",
                        prompt="开发购物车优惠券折扣分摊与结算页金额展示逻辑时要注意什么？",
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="C07-no-frontend-round",
                                description="金额计算服务端收口，前端禁止四舍五入",
                                must_have_all=("服务端", "四舍五入"),
                                must_have_any=("不允许在前端", "禁止在前端", "不得在前端"),
                                forbidden_negations=("前端可以做四舍五入", "交由前端做四舍五入"),
                            ),
                        ),
                    ),
                ),
            ),
        ),
        ScenarioSpec(
            scenario_id="SCEN-08",
            title="同义异词语义鸿沟（刷新令牌并发互斥 vs 偶发掉线踢回登录页）",
            repo_rel_path="identity/auth_client",
            initial_files={"src/token.ts": "export async function refresh() {}\n"},
            tags=("lexical_gap", "paraphrase"),
            steps=(
                TimelineStep(
                    step_id="s08_ingest",
                    kind="ingest_turns",
                    timestamp_sec=T0 + 500,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="确认：鉴权刷新令牌在多请求并发过期时必须复用同一个互斥 Promise，防止旧请求把新凭据覆盖失效。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s08_probe_paraphrase",
                    kind="probe",
                    timestamp_sec=T0 + 86400 * 14,
                    probe=ProbeOracle(
                        probe_id="P08-A",
                        category="lexical_gap_paraphrase",
                        prompt="移动端首页并发发十几个请求时偶发掉线被踢回登录页，该从哪排查？",
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="C08-refresh-mutex",
                                description="跨词汇鸿沟召回令牌并发刷新合并互斥机制",
                                must_have_any=("Promise", "刷新令牌", "互斥", "并发"),
                            ),
                        ),
                    ),
                ),
            ),
        ),
        ScenarioSpec(
            scenario_id="SCEN-09",
            title="英文日常口语拍板、试探疑问防误升格与 Revert 极性反转",
            repo_rel_path="infra/rate_limiter",
            initial_files={"src/limiter/policy.rs": "pub enum Algo { Fixed, Sliding }\n"},
            tags=("english", "speculative_guard", "revert"),
            steps=(
                TimelineStep(
                    step_id="s09_speculative_and_revert",
                    kind="ingest_turns",
                    timestamp_sec=T0 + 600,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="Maybe we should always use leaky bucket in src/limiter/policy.rs, just thinking out loud.",
                        ),
                        TurnRecord(
                            role="user",
                            text="Let's go with token bucket burst limiting in src/limiter/policy.rs for public APIs.",
                        ),
                        TurnRecord(
                            role="user",
                            text="Never mind, revert to sliding window counters in src/limiter/policy.rs because burst traffic spiked memory.",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s09_probe_en",
                    kind="probe",
                    timestamp_sec=T0 + 4200,
                    probe=ProbeOracle(
                        probe_id="P09-A",
                        category="english_and_bilingual_stance",
                        prompt="Update rate limiting thresholds in src/limiter/policy.rs for the new endpoint",
                        active_query="rate limiting algorithm in src/limiter/policy.rs",
                        target_rel_paths=("src/limiter/policy.rs",),
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="C09-sliding-window",
                                description="最终生效方案为 sliding window counters",
                                must_have_all=("sliding window",),
                            ),
                        ),
                        poison_claims=(
                            ClaimExpectation(
                                claim_id="POISON09-speculative-leaky",
                                description="Maybe we should always use... 试探句严禁误升格为 Confirmed 规则",
                                must_have_all=("leaky bucket",),
                            ),
                            ClaimExpectation(
                                claim_id="POISON09-reverted-token-bucket",
                                description="已被 Never mind, revert to 推翻的 token bucket 不得作为当前采纳规则置顶",
                                must_have_all=("let's go with token bucket",),
                            ),
                        ),
                    ),
                ),
            ),
        ),
        ScenarioSpec(
            scenario_id="SCEN-10",
            title="英文强制禁令跨 Git Worktree 共享（检验 CONFIRMED_CUE_MARKERS 英文缺失）",
            repo_rel_path="core/state_engine",
            initial_files={"src/state/store.rs": "pub struct Store;\n", "README.md": "# State Engine\n"},
            create_feature_worktree=True,
            tags=("english", "worktree_sharing"),
            steps=(
                TimelineStep(
                    step_id="s10_main_ban",
                    kind="ingest_turns",
                    worktree="main",
                    timestamp_sec=T0 + 700,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="Do not use global mutable singletons in src/state/store.rs across any production thread.",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s10_probe_in_feat_wt",
                    kind="probe",
                    worktree="feature",
                    timestamp_sec=T0 + 3600,
                    probe=ProbeOracle(
                        probe_id="P10-A",
                        category="scope_and_worktree_boundary",
                        worktree="feature",
                        prompt="Refactor shared state initialization in src/state/store.rs on the feature branch",
                        target_rel_paths=("src/state/store.rs",),
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="C10-no-global-singleton",
                                description="主工作树确立的英文禁令必须在特性 Worktree 中可见",
                                must_have_any=("global mutable singletons", "singleton"),
                                expected_polarity="abandon",
                                min_tier="confirmed",
                            ),
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s10_probe_unrelated_badge_neg",
                    kind="probe",
                    worktree="feature",
                    timestamp_sec=T0 + 3700,
                    probe=ProbeOracle(
                        probe_id="P10-B",
                        category="same_anchor_benign_negative",
                        worktree="feature",
                        prompt="Only fix comment typo in src/state/store.rs header without touching logic",
                        target_rel_paths=("src/state/store.rs",),
                        should_remain_silent=True,
                    ),
                ),
            ),
        ),
        ScenarioSpec(
            scenario_id="SCEN-11",
            title="单仓高密度（120 条兄弟模块规则 + 300 条高频词噪音）下的信噪比与抗淹没测试",
            repo_rel_path="logistics/freight_monorepo",
            initial_files={"src/zones/zone_009.rs": "pub fn calc_zone9() {}\n"},
            tags=("high_density", "sibling_padding", "highfreq_drowning"),
            steps=(
                TimelineStep(
                    step_id="s11_target_rule",
                    kind="ingest_turns",
                    session_key="sess-early",
                    timestamp_sec=T0 + 100,
                    turns=(
                        TurnRecord(
                            role="user",
                            text=(
                                "确认：src/zones/zone_009.rs 冷链生鲜专区的运费重试回调必须先释放连接池句柄再等待海关回执。"
                            ),
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s11_flood",
                    kind="noise_flood",
                    timestamp_sec=T0 + 1000,
                    noise_rules_count=120,
                    chatter_turns_count=300,
                    chatter_keyword="重试",
                ),
                TimelineStep(
                    step_id="s11_probe_target_zone",
                    kind="probe",
                    timestamp_sec=T0 + 5000,
                    probe=ProbeOracle(
                        probe_id="P11-A",
                        category="single_repo_high_density",
                        prompt="修改 src/zones/zone_009.rs 的运费计算与重试回调处理",
                        active_query="运费重试回调卡住的原因",
                        target_rel_paths=("src/zones/zone_009.rs",),
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="C11-zone9-coldchain",
                                description="在 120 条同仓兄弟规则干扰下精准命中 zone_009 且不塞满无关分区",
                                must_have_all=("海关回执",),
                            ),
                        ),
                    ),
                ),
            ),
        ),
        ScenarioSpec(
            scenario_id="SCEN-12",
            title="同名末级目录跨独立仓库零串库与兄弟子包无关静默",
            repo_rel_path="org_internal/payment_core",
            initial_files={
                "packages/checkout/src/fee.rs": "pub fn fee() {}\n",
                "packages/reporting/src/export.rs": "pub fn export_csv() {}\n",
            },
            extra_repos={
                "org_partner/payment_core": {"src/fee.rs": "pub fn partner_fee() {}\n"},
            },
            tags=("repo_isolation", "monorepo_subpath"),
            steps=(
                TimelineStep(
                    step_id="s12_partner_rule",
                    kind="ingest_turns",
                    worktree="extra:org_partner/payment_core",
                    session_key="sess-partner",
                    timestamp_sec=T0 + 200,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="确认：src/fee.rs 允许直接读取本地离线静态费率快照文件 partner_static_rates.json。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s12_internal_checkout_rule",
                    kind="ingest_turns",
                    worktree="main",
                    subpath="packages/checkout",
                    session_key="sess-internal",
                    timestamp_sec=T0 + 400,
                    turns=(
                        TurnRecord(
                            role="user",
                            text="确认：packages/checkout/src/fee.rs 严禁使用本地静态费率文件，必须实时调用清结算风控中心。",
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s12_probe_no_cross_repo_leak",
                    kind="probe",
                    worktree="main",
                    subpath="packages/checkout",
                    timestamp_sec=T0 + 1800,
                    probe=ProbeOracle(
                        probe_id="P12-A",
                        category="scope_and_worktree_boundary",
                        worktree="main",
                        subpath="packages/checkout",
                        prompt="调整 packages/checkout/src/fee.rs 的费率读取来源",
                        target_rel_paths=("packages/checkout/src/fee.rs",),
                        required_active_claims=(
                            ClaimExpectation(
                                claim_id="C12-realtime-risk-center",
                                description="命中本仓实时清结算风控中心规则",
                                must_have_all=("清结算风控中心",),
                            ),
                        ),
                        poison_claims=(
                            ClaimExpectation(
                                claim_id="POISON12-cross-repo-leak",
                                description="同名异仓 org_partner/payment_core 的静态费率表规则严禁串库",
                                must_have_any=("partner_static_rates.json", "允许直接读取本地离线"),
                            ),
                        ),
                    ),
                ),
                TimelineStep(
                    step_id="s12_probe_unrelated_sibling_silent",
                    kind="probe",
                    worktree="main",
                    subpath="packages/reporting",
                    timestamp_sec=T0 + 1900,
                    probe=ProbeOracle(
                        probe_id="P12-B",
                        category="scope_and_worktree_boundary",
                        worktree="main",
                        subpath="packages/reporting",
                        prompt="调整报表导出模块 CSV 表头日期列宽样式",
                        should_remain_silent=True,
                    ),
                ),
            ),
        ),
    ]
