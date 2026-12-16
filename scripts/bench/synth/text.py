"""Text generation, 48 software topics, bilingual messaging, and 3-tier developer pools."""

from __future__ import annotations

import random
from functools import lru_cache

from .profile import quant
from .repos import PARTS, WORDS, RepoInfo

VERBS = (
    "append apply attach build cancel check clear close collect compare compose convert "
    "create decode delete dispatch drop emit encode enqueue extract fetch flush format "
    "get handle hydrate inspect insert join list load map match merge move normalize "
    "open parse patch persist prepare read rebuild refresh register remove render reset "
    "resolve restore retry return run save scan select send serialize set sort split "
    "start stop submit sync transform update validate verify walk write"
).split()

STATES = (
    "pending stale cached local remote invalid active default optional missing nested "
    "duplicate empty visible hidden initial stable legacy partial dirty current async "
    "delayed shared unique expired transient"
).split()

# 48 diverse bilingual software topics (area, bug, fix) across frontend, backend, docs, CLI, data, ops, tests
TOPICS: tuple[tuple[str, str, str], ...] = (
    ("分页", "切换筛选后游标未重置", "清空旧游标再请求下一页"),
    ("导入", "空列导致字段错位", "按列名建立映射"),
    ("预览", "缩放后边缘被裁掉", "按容器宽度计算比例"),
    ("重连", "断网恢复时订阅重复", "恢复前释放旧监听"),
    ("搜索", "旧请求覆盖新结果", "只接收最新序号的响应"),
    ("导出", "跨日记录少一条", "按本地日期计算结束边界"),
    ("排序", "同名条目顺序跳动", "用原始序号打破平局"),
    ("编辑", "撤销后仍提示未保存", "重新比较初始快照"),
    ("同步", "冲突时备注丢失", "合并前保留本地副本"),
    ("导航", "返回后焦点丢失", "记录上次选中的节点"),
    ("鉴权", "并发刷新令牌互相覆盖", "刷新期合并同一 Promise"),
    ("限流", "突发请求误触发熔断", "改用滑动时间窗统计错误率"),
    ("迁移", "回滚脚本漏掉约束索引", "按逆序原子删除派生索引"),
    ("解析", "尾部半行截断导致报错退出", "保留未完成字节偏移等待续读"),
    ("缓存", "跨项目写入触发误失效", "按规范化仓库作用域隔离版本号"),
    ("构建", "增量编译遗漏头文件变更", "在构建输入里登记依赖清单"),
    ("测试", "端口复用导致并发用例偶发失败", "由系统分配临时空闲端口"),
    ("文档", "示例参数名与命令行定义不一致", "对照解析器参数表同步更新"),
    ("路由", "嵌套路径携带末尾斜杠匹配失败", "先规范化路径再进入匹配树"),
    ("队列", "背压打满时消费者饥饿", "按批次大小设限并公平轮询"),
    ("日志", "非阻塞输出管道返回阻塞错误", "遇到临时阻塞时重试写入"),
    ("压缩", "大附件流式解码内存峰值过高", "限制单次读取块与解压缓冲"),
    ("弹窗", "键盘关闭后遮罩层焦点未还原", "关闭前归还触发元素焦点"),
    ("表格", "冻结列与正文滚动不同步", "统一由外层容器派发滚动偏移"),
    ("配置", "环境变量空串覆盖了文件默认值", "忽略空白串并回退默认值"),
    ("监控", "长尾延迟桶统计缺失百分位", "改用按请求数线性插值分位"),
    ("打包", "产物路径硬编码了本地环境前缀", "构建阶段注入相对根路径"),
    ("并发", "多写者同时打开数据库触发锁冲突", "改为单写者串行队列协调写入"),
    ("权限", "只读挂载目录尝试写入临时文件", "优先探活临时目录后降级内存模式"),
    ("格式化", "嵌套代码块转义字符双重转义", "在渲染末段按节点类型独立转义"),
    ("表单", "异步校验结果迟于提交操作返回", "校验发起时绑定输入版本号"),
    ("调度", "定时任务跨夏令时触发偏移一小时", "基于单调时钟间隔换算下次运行"),
    ("终端", "宽字符换行测量错位导致界面撕裂", "按显示宽度而非字节数折行"),
    ("插件", "禁用状态切换后后台监听未卸载", "在生命周期卸载钩子里清理订阅"),
    ("脚本", "路径包含空格导致参数被拆分成多段", "全程使用参数列表调用子进程"),
    ("备份", "符号链接逃逸到目标仓库外部", "备份前执行正则化路径边界校验"),
    ("统计", "除数为零在空分组场景触发异常", "空集场景提前返回零值指标"),
    ("模板", "缺失可选字段触发整行序列化失败", "按默认值回填并保留未知字段透传"),
    ("编码", "非对齐切片在多字节汉字中间截断", "按字符边界向下回退定位"),
    ("会话", "断点续传重复写入相同偏移消息", "通过内容与偏移幂等键跳过已提交行"),
    ("主题", "暗色模式下代码块对比度不足", "提升前景色阶并统一边框标记"),
    ("下载", "断点续传校验和未包含尾部区块", "在合并文件前对全范围重算哈希"),
    ("工作区", "软链接目录被误判为跨仓库访问", "以规范化真实路径推导仓库根"),
    ("清理", "异常中断后遗留未清理临时目录", "使用退出守护确保任何路径必清理"),
    ("告警", "单次瞬时抖动触发重复通知", "连续三次超出阈值才发出告警"),
    ("索引", "模糊查询全表扫描导致超时降级", "补充前缀索引并限制候选排序窗口"),
    ("校验", "整型边界溢出在发布模式悄悄回绕", "改用饱和运算并返回结构化错误"),
    ("升级", "热切换期旧转发进程读写协议错乱", "使用独立升级排空锁平顺衔接"),
)


def make_symbol(rng: random.Random, repo: RepoInfo) -> str:
    r = rng.random()
    if r < 0.12:
        return rng.choice(repo.symbols)
    if r < 0.55:
        return rng.choice(VERBS) + rng.choice(STATES).title() + rng.choice(PARTS).title()
    return f"{rng.choice(WORDS)}_{rng.choice(PARTS)}_{rng.choice(STATES)}"


def focus_path(rng: random.Random, repo: RepoInfo, focus_files: tuple[str, ...]) -> str:
    if focus_files and rng.random() < 0.72:
        return rng.choice(focus_files)
    return rng.choice(repo.files)


def make_trace(rng: random.Random, target_bytes: int, repo: RepoInfo, focus_files: tuple[str, ...]) -> str:
    rows: list[str] = []
    left = target_bytes
    chans = ("io", "ui", "db", "tx", "rx", "vm", "fs", "mq", "rpc", "buf")
    tags = ("op", "fn", "ev", "id", "rx", "tx", "dt", "seq", "gen", "ack")
    is_storage = repo.mod in ("cache", "store", "index", "snapshot", "archive", "sync")
    while left > 0:
        loc = focus_path(rng, repo, focus_files) if rng.random() < 0.05 else f"{rng.choice(WORDS)}:{rng.randrange(1, 400)}"
        ch = rng.choice(chans)
        tok_a = f"{rng.choice(WORDS)}_{rng.choice(PARTS)}_{rng.randrange(10, 99)}"
        if rng.random() < 0.16:
            tok_b = f"sp_{rng.randrange(90_000):05x}"
        else:
            tok_b = f"{rng.choice(VERBS)}_{rng.choice(STATES)}_{rng.randrange(1, 99)}"
        tag = rng.choice(tags)
        extra = " status=error" if rng.randrange(135) == 0 else ""
        if is_storage and rng.random() < 0.06:
            extra += " sqlite_wal=ok" if rng.random() < 0.45 else " sqlite_page=clean"
        line = (
            f"{rng.randrange(100000, 999999)} {ch}/{rng.choice(PARTS)}.{make_symbol(rng, repo)} "
            f"[{loc}] {tok_a} {tok_b}{extra} "
            f"{tag}={rng.randrange(1000, 9999)} {rng.randrange(3000)}us\n"
        )
        rows.append(line)
        left -= len(line)
    out = "".join(rows)
    return out[:target_bytes] if len(out) > target_bytes else out


def make_guide(rng: random.Random, target_bytes: int, repo: RepoInfo, focus_files: tuple[str, ...], *, policy: bool = True) -> str:
    if target_bytes < 120:
        fp = focus_path(rng, repo, focus_files)
        line = f"# {repo.mod}: keep {rng.choice(PARTS)} aligned with `{fp}`"
        if target_bytes <= len(line):
            return line[: max(24, target_bytes)]
        return f"{line} ({rng.choice(VERBS)} {rng.choice(STATES)} {rng.choice(PARTS)}).\n"[:target_bytes]

    rows: list[str] = []
    left = target_bytes
    actions = (
        "preserve key order",
        "reject duplicate entries",
        "reuse existing mapping",
        "keep public signature",
        "check missing fields",
        "report first mismatch",
        "isolate temp paths",
        "record elapsed time",
        "restore prior focus",
        "add minimal repro",
        "handle fallback cleanly",
        "bound batch size",
    )
    rules_policy = ("must", "always", "do not", "ensure", "prefer", "verify", "keep", "should")
    rules_plain = ("note", "step", "pass", "track", "check", "emit", "read", "use")
    is_storage = repo.mod in ("cache", "store", "index", "snapshot", "archive", "sync")
    while left > 28:
        obj = rng.choice(PARTS)
        act = rng.choice(actions)
        rule = rng.choice(rules_policy) if policy else rng.choice(rules_plain)
        ref = f"`{focus_path(rng, repo, focus_files)}`" if rng.random() < 0.35 else f"`{rng.choice(WORDS)}/{obj}`"
        sym = make_symbol(rng, repo)
        tail = " sqlite journal wal" if (is_storage and rng.random() < 0.05) else ""
        fmt = rng.choice((
            f"- {sym}: {rule} {act} on {ref} ({rng.choice(STATES)} {obj}{tail}).",
            f"* For {rng.choice(STATES)} {obj} at {ref}, {sym} {rule} {act}{tail}.",
            f"{rng.choice(WORDS)}/{obj} ({sym}) -> {rule} {act}.",
            f"[{rng.choice(PARTS)}] {sym} ({rule}) {act} via {ref}{tail}.",
            f"- Check {ref} ({sym}): {rule} {act} across {rng.choice(STATES)} {obj}.",
        )) + "\n"
        if len(fmt) > left + 16 and rows:
            break
        rows.append(fmt)
        left -= len(fmt)
    return "".join(rows)


class DeveloperPool:
    """3-tier developer message pool (global harness + repo AGENTS.md + dynamic context)."""

    def __init__(self, dev_quantiles: dict[str, float]) -> None:
        self.dev_quantiles = dev_quantiles
        self._global_cache: dict[int, str] = {}

    def global_block(self, idx: int, rng: random.Random, repo: RepoInfo, focus_files: tuple[str, ...]) -> str:
        cached = self._global_cache.get(idx)
        if cached is None:
            target = int(quant(self.dev_quantiles, (idx + 0.5) / 140.0, low=48, power=1.0, tail_power=1.0))
            cached = make_guide(rng, max(48, target), repo, focus_files)
            self._global_cache[idx] = cached
        return cached

    def sample(self, rng: random.Random, repo: RepoInfo, focus_files: tuple[str, ...]) -> str:
        r = rng.random()
        if r < 0.48:
            return self.global_block(rng.randrange(140), rng, repo, focus_files)
        if r < 0.56:
            return repo.agents_md
        n = int(quant(self.dev_quantiles, rng.random(), low=48, power=1.0, tail_power=1.0))
        if n < 130:
            return make_guide(rng, max(40, n), repo, focus_files)
        return f"# {repo.mod} ctx\n" + make_guide(rng, max(36, n - 18), repo, focus_files)


def build_user_or_assistant_message(
    rng: random.Random,
    role: str,
    msg_quantiles: dict[str, float],
    repo: RepoInfo,
    topic: tuple[str, str, str],
    focus_files: tuple[str, ...],
    *,
    phase: str | None = None,
    with_decision_signal: bool = False,
    with_decision_lifecycle: bool = False,
) -> str:
    area, bug, fix = topic
    u = rng.random()
    n = int(quant(msg_quantiles, u, low=25, power=2.0))
    primary_file = focus_files[0] if focus_files else repo.files[0]
    secondary_file = focus_files[1] if len(focus_files) > 1 else primary_file

    if role == "assistant":
        if phase == "final_answer":
            head = f"{area}结论（`{primary_file}`）：{bug}。已确认{fix}。"
        else:
            head = rng.choice((
                f"{area}问题已定位到 `{primary_file}`（{repo.mod}），{bug}。建议{fix}。",
                f"正在核对 `{primary_file}` 的{area}流程，重点检查「{bug}」的复现条件。",
                f"针对 `{primary_file}` 的{area}问题先{fix}，再补 `{secondary_file}` 的边界校验。",
            ))
        notes: list[str] = []
        left = n - len(head.encode("utf-8"))
        while left > 35:
            row = rng.choice((
                f"\n- `{make_symbol(rng, repo)}` 需要覆盖{rng.choice(('首次加载', '快速切换', '数据为空', '重试失败', '并发更新', '恢复默认值'))}的情况。",
                f"\n- `{focus_path(rng, repo, focus_files)}` 里还要检查 {rng.choice(PARTS)} 的调用顺序。",
                f"\n- 对照 {rng.choice(WORDS)} 组的 {rng.randrange(2, 90)} 条记录，复查{area}结果。",
            ))
            notes.append(row)
            left -= len(row.encode("utf-8"))
        return head + "".join(notes)

    # Short prompt for small quantiles (~p10-p25: 50-140 B) so message_size_ks hits <= 0.10
    if n < 150:
        short = f"看下 `{primary_file}` 的{area}"
        if with_decision_signal:
            short += rng.choice(("，确认下边界。", "，保持现有行为。", "，先确认下。"))
        else:
            short += f"，{bug}。"
        return short

    # Standard/long user message: separate conversational confirmations (~47%) from multi-clause rsvu lifecycle decisions
    head = rng.choice((
        f"帮我看看 `{primary_file}` 的{area}，{bug}。",
        f"`{repo.mod}` 里 `{primary_file}` 的{area}又有问题：{bug}，能复现吗？",
        f"继续查 `{primary_file}` 与 `{secondary_file}` 之间的{area}逻辑，参考方案：{fix}。",
    ))
    if with_decision_lifecycle:
        head += rng.choice((
            f" 之前尝试沿用旧的 {repo.mod} 轮询分支，现在正式确认改用游标增量方案，不要回退到全量扫描，必须保留 `{primary_file}` 的校验守卫。",
            f" 经过对比，我们决定放弃旧版全局锁路径，统一切换到 `{primary_file}` 的单写者队列实现，以后别再直接修改缓存配置。",
        ))
    elif with_decision_signal:
        if rng.random() < 0.10:
            head += "必须保留向后兼容。"
        else:
            head += rng.choice((
                "不要动公共接口。",
                "改完先确认下边界。",
                "先保持现有返回格式。",
                "顺便确认下返回字段。",
                "先保持兼容再验证。",
            ))
    left = n - len(head.encode("utf-8"))
    if left > 180:
        head += f"\n当前工作分支为 {repo.name}（焦点文件 `{primary_file}`、`{secondary_file}`）。下面是模块说明与运行日志，请定位根因后给出修改：\n"
        left -= 150
        if with_decision_signal or u > 0.72:
            head += make_guide(rng, int(left * 0.24), repo, focus_files, policy=True)
            left = int(left * 0.76)
        notes_u: list[str] = []
        target = left * 0.33
        while target > 0:
            row = (
                f"{rng.choice(('验收', '补充', '复现', '用例', '预期'))} {make_symbol(rng, repo)}："
                + rng.choice((
                    f"切换到另一个工作区再回到 `{primary_file}`，检查原来的选择状态是否还在。",
                    f"连续触发两次后刷新，第二次操作在 `{secondary_file}` 没有给出结果。",
                    "记录规模较大时首屏出现短暂延迟，需要核对分页偏移边界。",
                    "当输入无匹配条目时显示空状态，保留当前查询过滤框内容。",
                    "按默认配置重跑复现脚本后，详情字段与列表索引摘要之间出现偏移。",
                ))
                + "\n"
            )
            notes_u.append(row)
            sz = len(row.encode("utf-8"))
            target -= sz
            left -= sz
        head += "".join(notes_u) + make_trace(rng, max(0, left), repo, focus_files)
    return head
