---
name: subagent-dispatch
description: >-
  混合子代理交互式分发协议（Antigravity Swarm + DeepSeek Harness MCP v3.3.0+/v3.4.0+）：凡准备调用子代理（dsh_dispatch_subagents、invoke_subagent、swarm）执行拆解任务或异构模型交叉审查时必须先加载并执行本技能。动态并行调用 dsh_list_models 与 swarm(action="models", all=True) 获取 DSH 内置白名单全量模型（含服务端版本与并发容量自省）及 AGY Gemini 4 系列 + Gemini 3.8 Flash 模型（含实时配额），向用户汇报子代理任务拆解草案，并按跨引擎总工位数 N=6 分水岭执行双模式弹窗选型（N<=6 逐工位单选；N>6 同构分片合并为任务组多选 Round-Robin，专职异构工位保持单选）；用户确认后高并发执行（DSH 自动启用最高思考强度，AGY 按所选档位执行）。
---

# 混合子代理交互式分发协议（Hybrid Subagent Dispatch Protocol）

> **归档说明**：本文档为历史协议快照（适配 `dsh-subagent` MCP `v3.3.0+` / `v3.4.0` 与 Antigravity `swarm`），示例中的受限通道前缀已脱敏泛化。如需继续演进的多引擎编排底座，请参阅继任项目 [subagent-dock](https://github.com/Fnw-quqi/subagent-dock)。

## 核心原则

1. **未经用户确认，严禁直接调用 `dsh_dispatch_subagents`、`invoke_subagent` 或 `swarm` 派发业务子代理。**
2. **双模式选型（以整份草案跨引擎总工位数 `N = 6` 为分水岭）且选项全量透明**：
   - **`N ≤ 6`（精细逐位单选）**：无论职责异构或同构分片，为每个工位单独出 1 道单选题（共 `1 + N` 题）。
   - **`N > 6`（同构按组多选 Round-Robin + 专职单选）**：职责、能力、权限模式与输入输出契约一致且仅分片对象不同的多工位合并为 **1 道任务组多选题（`is_multi_select: true`）**；专职异构角色保持单选题（共 `1 + 任务组数 + 独立工位数` 题）。
   - **严禁裁剪候选池**：每道模型题的 `options` 必须完整列出第一步筛选出的全部可用模型，严禁删减或挑子集。
3. **思考强度默认最高档（含 Neon 中档省额度特例）**：弹窗不问思考强度。DSH 传 `reasoning_effort: "auto_max"`（`max > xhigh > high > medium > low`）；AGY `swarm` 默认选对应模型族最高思考档型号，**且额外为 `gemini-4-neon` 并列提供 `gemini-4-neon-medium`（Medium）选项以节省 AGY 配额**。
4. **最小必要权限与双分支交付**：
   - **DSH**：只读审查/核验传 `permission_mode: "read-only"`（严禁写任何文件，定长结构化回复交付）；单工作区读写传 `"workspace-write"`；跨目录读写传 `"danger-full-access"`。
   - **AGY Swarm**：只读传默认 `workspace: "inherit"`；并发编辑同仓库分配 `"share"` 或 `"branch"`，且并发可写分片必须预先锁定互斥目标路径，严禁改同一文件或共享索引。
5. **正文承诺弹窗同回合必调 `ask_question`**：只要正文写出「见下方卡片」等引导语，**必须同回合实际调用 `ask_question`**；若当前环境无法调用 `ask_question`，严禁写弹窗引导语，直接纯文本列完整编号池等待回复。
6. **模型/通道级在途并发软上限（优先于全局 12 路池）**：
   - **受限代理通道滑窗示例（如低配额或凭据池受限的 `<limited-provider>/*` 通道）**：普通短任务不额外限流；**长任务**（多轮工具、多图视觉、长文转录、深度审稿）同时未终态（`queued`/`running` 含 `retry_state: "backoff"`）总数建议严格 **`≤ 2` 路**，超出部分留主线程待发队列按「完 1 补 1」滑窗补位，不阻塞其他模型并发。

---

## 标准 4 步执行流水线

### 第一步：实时探测双端可用模型池与服务端版本门禁

每次准备派发前，必须**并行调用**以下两工具实时获取候选模型，**严禁硬编码模型列表**：

1. **DSH 模型池与版本自省（`dsh_list_models`）**：
   - 选型卡片全量采用返回的 `subagent_recommended_models`（`allowed_for_subagent: true` 白名单模型）及其 `max_reasoning_effort`；**严禁将仅供排查/特殊授权核对的 `non_whitelisted_models` 或 `web` profile 模型混入选型池**。
   - 若返回非空 `drift_warnings`，在正文顺带提醒用户。
   - **版本与热过渡兼容门禁**：检查 `server_version`。当 `server_version >= "3.3.0"` 且工具 Schema 支持 `maxItems: 12` 时按单批 `12` 项派发（否则单批退守 `≤ 6` 并提醒空闲时重启生效；选型分水岭仍按整案 `N = 6`）。`v3.4.0+` 内置紧凑内联回包与 `wait_timeout_sec ≤ 150s` 服务端钳制；本协议不传任何新版专属参数键，对尚未重启的 `v3.3.0` 驻留进程 **100% 参数兼容**。
2. **AGY 原生模型池（`swarm(action="models", all=True)`）**：
   - 仅筛选 **Gemini 4 系列**（含 `gemini-4-*` 及 `Orchestrator` 变体）**与 `gemini-3.8-flash`**；不列 `claude-*`、`gpt-oss-*` 等其他系列。
   - 按模型族去重，**每型号默认仅保留最高思考强度档位，唯独 `gemini-4-neon` 额外并列保留 `gemini-4-neon-medium` 供用户省额度选用**，读取实时 `quotas`（剩余配额），统一走 `swarm` 精确指定型号（不列 `invoke_subagent` 的 `inherit`）。
3. **查阅运行观测备忘**：涉及多页长文/多图重任务、大批量并发（`N > 6`）或无人值守长任务时，可查阅本技能目录的运行观测记录（参见模板 [references/runtime-observations.example.md](./references/runtime-observations.example.md)，按需复制为本地 `runtime-observations.md` 维护），参考通道稳定性、单步输出上限与超时落盘特征设定切片粒度、写盘节奏与 `timeout_sec`（仅作非硬约束工程参考，严禁当静态能力排位表；新实测不符时直接推翻并提醒更新）。

---

### 第二步：在对话正文清晰列出「子代理任务拆解草案」

在调用 `ask_question` 同回合（或之前），在正文简明汇报：
1. **整案总工位数 `N`（跨引擎合并计数，严禁按批拆分重算）与探测到的可用模型数**（DSH `M` 个 + AGY `P` 个）。
2. **拟派发工位 / 任务组清单**：
   - **工位序号（`0..N-1`）、简称（`name`）与所属分组**；
   - **任务定档与受众标注（必写）**：难度（**简单 / 中等 / 难**，按出错隐蔽度与推理/视觉/审美深度定档，非篇幅长短）+ **是否面向用户直接阅读的文字/视觉呈现专项**；
   - **工作性质与动态推荐理由（必写）**：结合实时模型池、配额余量、定档及异构防盲区需求（高难盲审/终裁尽量错开主控与作者模型族），一句话写明 `(Recommended)` 推荐理由（大批量同构分片可提示多选混搭分摊风险；严禁套用静态排位表）；
   - **双端对齐 `cwd` 与权限映射**：明确 DSH `permission_mode` 与 AGY `workspace`；已授权可写任务必须列出**各分片独占目标文件路径或互斥写集**；
   - **具体目标与回传预算简述**：核验对象、验收判据及可见输出字数上限。

---

### 第三步：调用 `ask_question` 弹出双模式模型选择卡片

一次性调用 `ask_question`（不询问思考强度）：
1. **第 1 题（总派发确认）**：
   - `question`: `"是否确认按所选模型派发子代理？（DSH 自动启用最高思考强度，AGY 按所选档位执行）"`
   - `options`: `["(Recommended) 确认按所选模型并发派发子代理（DSH 自动启用最高思考强度，AGY 按所选档位执行）", "暂不派发子代理，由主线程直接执行"]`
2. **模型选择题（按整案 `N` 分流）**：
   - **`N ≤ 6`**：第 `2 ~ N+1` 题为每个工位单独出 1 道单选题（`is_multi_select: false`）。
   - **`N > 6`**：每个同构任务组合并出 **1 道多选题（`is_multi_select: true`）**（题干注明组名、分片数 `G`、性质及勾选多模型 Round-Robin 分摊说明）；专职异构工位仍各出 1 道单选题。
   - **选项格式（完整包含第一步筛选的全部模型，动态选 1 个最契合者置顶加 `(Recommended) `）**：
     - DSH：`[DSH] <provider>/<model> — <显示名> (最高强度: <max_reasoning_effort>)`
     - AGY：`[AGY·swarm] <model_id> — <display_name> (余量: <quota_remaining>)`
3. **组多选确定性 Round-Robin 绑定（先冻结映射、后分引擎、再切批）**：
   - 按出题展示顺序对用户勾选项去重得 `M[0..K-1]`（满足 `1 ≤ K ≤ G`），组内工位 `i = 0..G-1` 一次性冻结绑定 `M[i % K]`，跨批次、断连重查或失败续跑**严禁重置游标或私自换模型**。
   - 若空选（`K = 0`）、超选（`K > G`）或 `Other` 输入含型号/比例/权限歧义，须回显确认，严禁静默截断或代选。
4. **特殊放行单独授权**：仅当用户明确指令使用白名单外已配置模型时，核对 `dsh_list_models` 返回的 `non_whitelisted_models`（旧驻留进程回退查 `configured_models`）后方可传 `allow_non_whitelisted: true`，**严禁私自附加绕过白名单**。
5. **`/goal` 无人值守整池硬错备援预授权（可选，仅开启 `/goal` 时加问 1 题或并入确认）**：可由用户事前明确授权——当某一代理通道触发第四步 5.② 的「整池硬错熔断」时，仅对「未派发」或「已终态且核盘缺件」的受影响分片，自动换新 `idempotency_key` 交由**同任务组已勾选的其余健康白名单模型**或**主控直接兜底**接管（严禁重排其余健康工位的冻结 Round-Robin 绑定，严禁提权或动用未勾选模型，台账如实登记）；未获事前明确授权时，一律按常规硬错停下汇报。

---

### 第四步：高并发派发、多批快速入队、分片交付与三轨弹性续跑

用户确认派发后（若选主线程直接执行则在主线程完成）：

1. **无副作用预检**：如需校验大批量参数，调用只读 `dsh_validate_subagents(tasks=[...])`；**严禁向 `dsh_dispatch_subagents` 传非法 `permission_mode` 充当空跑测试**。
2. **分引擎切批、等待窗口与受限通道滑窗纪律（所有单次等待均须 `≤ 150s`，避开平台 `180s` 硬超时）**：
   - **单批上限与提示词精炼**：单次 `dsh_dispatch_subagents` 最多 `12` 项；高并发内联 `prompt` 独立精炼（建议 `300～500` 字，仅写路径锚点、判据、权限/写集与回传格式，不写“同上”，整包 JSON `< 16 KiB`）。仅现成提示词文件或已获写授权任务可用 `prompt_file`；**`read-only` 任务严禁越权新建文件迎合 `prompt_file`**。
   - **跨引擎调用隔离**：`dsh_dispatch_subagents` **严禁与大段 `swarm(action="add", ...)` 混在同一并行工具块齐发**。
   - **等待窗口分流**：
     - **纯单批 DSH（`≤ 12` 项、无并行 Swarm、且无受限通道待补发滑窗队列）**：直接传 `wait_timeout_sec=90`。
     - **多批 DSH、DSH + Swarm 混合并发、或存在受限通道滑窗待发队列**：所有初始及补发的 `dsh_dispatch_subagents` 统一传 **`wait_timeout_sec=0.05`**（严禁传 `0`），批间不插 `dsh_wait_jobs`，快速投完当前可入池批次并合并 `summary.running_job_ids`，紧接着在独立调用中发出 `swarm(action="add")`。
   - **受限通道（如 `<limited-provider>/*`）长任务滑窗补位**：超上限（如严格 **`≤ 2` 路**）的长任务留在主线程待发队列（其余不受限模型与短任务照常填满 12 路池）；有待补发队列期间，`dsh_wait_jobs` 传 **`wait_timeout_sec=30`** 轮询空槽，每确认 `1` 个受限通道长任务进入终态即以 `wait_timeout_sec=0.05` 补发 `1` 个（若触发下述 5.② 整池硬错熔断则立即冻结该通道剩余待发队列，不阻塞其他通道）；待发队列清空后恢复常规 **`wait_timeout_sec=90`**。
   - **分级超时、原子清单早退与增量收集**：
     - 高难推理/终裁工位首轮建议 `timeout_sec >= 1200`（跨文件代码+数学+多图联合盲审建议 `1500～1800s`）；重体力多页/长输出可写分片优先按「页数 × 图式密度」压小单片负载，维持首轮 `1500～1800s`，提示词强制采用**逐页/分段增量落盘**（严禁读完全部页后再单步一次性输出整份长文，既防单步输出上限截断也防超时零落盘），并写明「落盘并运行 1 次确定性校验通过后立即结束回复，禁止无报错循环自检」（格式脚本校验不替代异构内容审核）。
     - **原子完工清单安全早退（防尾部空转占槽）**：可写分片若约定最后一步原子写入完工清单（如 `*_manifest.json`，含 `completed: true` 及全部目标文件实际字节数与 SHA256），主线程在途巡检读到 `completed: true` 且核验磁盘文件哈希 100% 吻合后，可调 `dsh_wait_jobs(job_ids=[...], cancel=True)` 提前终止尾部空转（**严禁仅凭文件存在或 `mtime` 静止强杀**，防流等待假静止造成半截残文件）；须再经 `dsh_wait_jobs` 确认该 `job_id` 进入 `"cancelled"` 终态后方可释槽补位，并将产物验收单独登记（旧 `idempotency_key` 永久绑定 `cancelled`，严禁复用）。
     - 每轮 `dsh_wait_jobs` **仅传入尚未终态的 `job_id`（`queued`/`running`，含 `retry_state: "backoff"`），严禁重复传回已终态 ID**；已完工只读/已合入的 Swarm 工位及时 `swarm(action="kill")` 回收。
3. **分片交付与防爆上下文契约**（MCP 服务端对 `final_answer` 等业务正文无损原样返回，`v3.4.0+` 仅精简空值与在途冗余元数据防大包转存落盘；**严禁为压缩回包改变任务最小权限**）：
   - **`read-only` 分片**：严禁写任何文件；单片可见回复建议 `≤ 600` 字、最多列 `3` 条高优发现，固定含：`分片ID | 已查范围 | 结论状态 | 严重度+主张+精确路径:行号/记录锚点 | has_more`。
   - **可写分片（`workspace-write` / `danger-full-access` / Swarm `share`）**：严守互斥写集（公共汇总仅由主线程或全完工后单一步骤写入）；详情落独占目标文件，`stdout` 仅回传 `≤ 200` 字的「分片ID + 约定路径 + 关键结论与验收结果」。
4. **参数熔断、保留前批与幂等防重派**：
   - 确属参数构造错误时同引擎允许核对 Schema 修正重试 **1 次**；连续第 **2 次**失败立即停发熔断并汇报原始报错与实际 `received_args_shape`（无该字段时不得编造），严禁擅自切 `swarm` 兜底。
   - 后批触发熔断时，停止未受理后批与未 `add` 的 Swarm 工位，**不取消前序已受理作业**，待前批收尾后分列汇报。
   - 每分片用稳定唯一 `idempotency_key`；断连受理未知时优先等已知 `job_id` 或**仅传原 `tasks` 数组**（剥离 `wait_timeout_sec` 等非 Schema 字段）调 `dsh_validate_subagents` 核查；遇 `status: "idempotent_result_evicted"` 严禁重跑，直接仅传 `session_id` 调 `dsh_get_session_detail` 取回历史结果。
5. **R / A / B 三轨弹性抗限流与续跑（保持原模型、原引擎、原权限，严禁私自换模型，仅第三步第 5 项事前预授权的 `/goal` 整池硬错备援除外；`summary.all_completed` 仅代表 `all_terminal`，须逐项核查 `status` 与 `all_succeeded`）**：
   - **① 在途与服务端 R 轨冷却（`status` 为 `"queued"`/`"running"`，含 `retry_state: "backoff"`）**：`v3.3.0+` 对零副作用遭 `429 RATE_LIMIT`（非余额耗尽）或 `503` 的作业在同一 `job_id` 内自动释放槽位并执行最多 `4` 次退避重排（`5s→15s→30s→60s`，预算上限 `180s`）；**主线程只管继续 `dsh_wait_jobs`，严禁重复新派**。
   - **② 硬错误、整池熔断、无档秒挂及 R 轨耗尽（单作业 0 次重试）**：单作业遇 `retryable: false` 硬错（`AUTH`、`QUOTA`、`INVALID_REQUEST`、`IMAGE_OFFLOAD_REQUIRED`、`NOT_ADOPTABLE`、`CWD_MISMATCH`、`CANCELLED`、白名单拦截），或终态 `retry_class` 为 `"rate_limit"`/`"overload"` 且 **`overload_exhausted_reason` 非空**（**严禁再滑入轨道 B 重试**），或非 R 轨首轮秒挂且无有效可续存档（严禁私自新开空白会话盲重跑）时，该作业立即终止重试。**同通道整池熔断**：同一通道/凭据池在 `5` 分钟内有 `≥ 2` 个不同作业连续报同类 `AUTH`/`QUOTA` 硬错，或明确返回整池凭据不可用（如 `auth_unavailable`）时，立即冻结待发队列中该通道全部未发任务（已在途作业仍只等终态）；常规模式下立即停发该通道并汇总汇报，仅在 `/goal` 模式且已获第三步第 5 项事前明确授权时，按预授权备援接管未派发或终态缺件分片。
   - **③ `session_busy`（会话锁冲突，独立探测不扣 B 轨）**：等待 `5s` 后按原 `session_id` 重试 **1 次**；仍繁忙则停下请用户关桌面会话或授权新开。
   - **④ 轨道 A — 本轮有新增实质进展续跑轨（`retryable: true` 且 `progress_made: true`，不扣 B 轨，最多连续 8 轮）**：可写分片遇 `JOB_TIMEOUT` **第一步先直验独占目标文件是否已完整落盘达标**（达标直接收尾）；未完则**换新 `idempotency_key`** 按原 `session_id` 续跑（半途写盘遇 `429/503` 先等 `10～15s`；任务量大可将 `timeout_sec` 调至 `1500～1800s`）；只读探索超时直接发收敛提示词：
     - 常规续写提示词：`请直接承接上文进度继续完成剩余工作，不要重复已完成的内容，直接输出后续操作、分析与结论。`
     - 只读发散超时收敛提示词：`你上一轮因超时中断，请停止继续发散探索，直接基于已有发现整理并输出最终结论。`
   - **⑤ 轨道 B — 原会话可续但本轮零新增进展瞬时故障轨（`retryable: true`、`progress_made: false` 且无新产物、非 R 轨耗尽，最多累计 4 次）**：**换新 `idempotency_key`** 按原 `session_id` 重试（`rate_limit`/`overload` 间隔 `10～30s`，`TIMEOUT`/`TRANSPORT`/`EMPTY_RESPONSE`/`SERVER` 间隔 `3～5s`）。
   - **⑥ `PI_AI_ERROR` 思考耗尽输出上限空回复（如 `spent on reasoning` / 单步输出截断）**：**严禁原样重试**（直接重发仍会重复烧光单步额度）；**常规模式下立即停下汇报**原始报错与已有进度，等待用户决定；**仅在 `/goal` 无人值守模式下**，允许改写提示词**拆小单步输出粒度**（如改为逐页/分段增量写盘、收紧探索范围）后换新 `idempotency_key` 续跑或重开该分片，并在台账如实登记。
   - 触及轨道 A（8 轮）或轨道 B（4 次）上限仍未完，立即停下如实汇总各轮 `error_code`、`overload_exhausted_reason`、`session_id` 与已有部分产出。
