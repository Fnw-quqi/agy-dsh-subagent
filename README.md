# agy-dsh-subagent

> [!IMPORTANT]
> **历史归档声明（Archived Snapshot · `v3.4.0`）**
> 本仓库为早期在 Google Antigravity（AGY）中桥接 DeepSeek Harness CLI（`dsh --profile headless`）的上一代子代理编排实践留念归档，**不再持续更新或维护**。
>
> 本项目沉淀下来的服务端容错状态机、零副作用门禁、通道并发治理与硬只读沙箱经验，已全面演进重构为跨平台（macOS & Windows）新一代多引擎子代理编排器 👉 **[subagent-dock (`sadock`)](https://github.com/Fnw-quqi/subagent-dock)**。如需实际部署使用，请直接移步继任项目。

---

## 项目简介

`agy-dsh-subagent`（原内部代号 `dsh-subagent` + `subagent-dispatch`）是一套面向 **Google Antigravity** 的单文件 Python Stdio MCP 服务端与配套混合调度协议：

- **桥接目标**：把本地 DeepSeek Harness CLI（`dsh --profile headless`）封装成 Antigravity 可直接调用的 5 个 MCP 工具，使其能够以硬沙箱、高并发、可续跑的方式承担批量读写与异构盲审任务；
- **混合编排**：配套 [skill/subagent-dispatch/SKILL.md](./skill/subagent-dispatch/SKILL.md) 将 DSH 12 路后台池与 Antigravity 原生 `swarm` 统一在同一套交互式选型与三轨续跑协议下。

---

## 核心工程亮点（`v3.4.0`）

### 1. 单文件 Python Stdio MCP 服务端（[dsh_subagent_mcp.py](./dsh_subagent_mcp.py)）

全量 4,785 行、仅依赖 `PyYAML`，围绕生产环境大批量并发稳定性做了深度加固：

- **5 个分层 MCP 工具**（3 `eager` + 2 `lazy`）：
  - 高频入口：`dsh_list_models`（白名单模型与配置漂移自省）、`dsh_dispatch_subagents`（高并发派发）、`dsh_wait_jobs`（等待/取消）；
  - 辅助工具：`dsh_validate_subagents`（无副作用预检与幂等状态核查）、`dsh_get_session_detail`（历史驱逐结果回查）。
- **YAML 1.2 Core 安全解析器（`DshYamlLoader`）**：修正 PyYAML 默认 YAML 1.1 将无引号 `off`/`on` 强转为布尔值 `False`/`True` 进而破坏 DSH `--patch` 往返的隐蔽 Bug，同时容忍 `!!js` 标签并拒绝重复键。
- **两阶段原子准入与 12 路并发池**：单批最多 12 项原子校验（任一项非法则全批不启动）；FIFO 150–250ms 错峰启动防瞬时突发限流；解耦幂等账本（SHA-256 参数指纹绑定 + LRU 驱逐防断连重派）。
- **零副作用门禁的 R 轨自动退避**：作业遭遇 `429 RATE_LIMIT`（非余额耗尽）或 `503` 时，流式解压 `.zstd` 会话存档验真确认**零写文件/零工具副作用**后，才在同一 `job_id` 内释放并发槽位并自动执行 `5s → 15s → 30s → 60s`（总预算 `180s`）退避重排。
- **沙箱隔离与多实例安全治理**：支持 `read-only` / `workspace-write` / `danger-full-access` 三级权限预设、防递归子代理嵌套、多 MCP 实例并发安全的 PID/临时补丁清理（`fcntl` 文件锁）、紧凑内联回包，以及 `wait_timeout_sec ≤ 150s` 服务端钳制（安全避开宿主 `180s` RPC 硬超时）。

### 2. 配套混合调度协议（[skill/subagent-dispatch/SKILL.md](./skill/subagent-dispatch/SKILL.md)）

- **`N = 6` 双模式交互选型分水岭**：整案 `N ≤ 6` 逐工位单选、`N > 6` 同构任务组多选确定性 Round-Robin 冻结绑定；
- **R / A / B 三轨弹性续跑**：区分服务端 R 轨零副作用退避、有实质进展的 A 轨断点续跑、零进展瞬时故障 B 轨，以及硬错误/同通道整池熔断；
- **原子完工清单安全早退**：配合目标文件 SHA-256 校验提前终止模型尾部空转，避免高耗时工位长时间空占并发槽；
- **泛化观测备忘模板**：见 [skill/subagent-dispatch/references/runtime-observations.example.md](./skill/subagent-dispatch/references/runtime-observations.example.md)。

---

## 为什么停更并演进到 `subagent-dock`？

在经历了多轮数十片高并发重任务实战后，这套一代方案暴露了 4 个结构性天花板，也直接催生了后续演进：

| 维度 | `agy-dsh-subagent`（一代归档） | [subagent-dock](https://github.com/Fnw-quqi/subagent-dock)（继任者） |
| :--- | :--- | :--- |
| **容错大脑所在层** | 108 行厚重 `SKILL.md`，依赖主模型背诵状态机与轮询 | 下沉为服务端单 Actor CAS 状态机，技能瘦身至 ~35 行极薄入口 |
| **引擎与跨平台** | 单 DSH CLI + POSIX `fcntl`（偏向 macOS） | Node.js 原生跨平台（macOS & Windows）+ `codex exec` / `dsh headless` 双自研驱动 |
| **可观测性** | 对话内轮询 `dsh_wait_jobs`，黑盒等待 | 单前端双态中英可视化看板（AGY 原生 `ui://` 侧栏 + 本机 Web GUI） |
| **宿主原生替代** | 在多引擎宿主兴起前补齐跨模型子代理能力 | 在 T3 Code 等新一代原生编排宿主中可直接走原生委派；独立桌面端由 `subagent-dock` 统一收口 |

---

## 简要演进里程碑

- **`v3.1.0`**：确立单文件 Stdio MCP 架构、基础并发派发、三级沙箱权限与 `session_id` 断点续跑；
- **`v3.2.0`**：引入两阶段原子准入、`dsh_validate_subagents` 无副作用预检与解耦幂等账本；
- **`v3.3.0`**：升级 12 路并发池、FIFO 错峰启动、流式 `.zstd` 零副作用门禁与 R 轨 `429/503` 自动退避重排；
- **`v3.4.0`（归档终版）**：引入紧凑回包、`150s` RPC 等待钳制与 YAML 1.2 Core 解析加固，随后完成脱敏归档并交棒给 `subagent-dock`。

---

## 仓库目录

```text
agy-dsh-subagent/
├── LICENSE
├── README.md
├── requirements.txt
├── dsh_subagent_mcp.py                                # v3.4.0 单文件 Stdio MCP 服务端
├── examples/
│   └── mcp_config.example.json                        # Antigravity MCP 接入配置样例
└── skill/
    └── subagent-dispatch/
        ├── SKILL.md                                   # 混合子代理调度协议（归档脱敏版）
        └── references/
            └── runtime-observations.example.md        # 通道与模型运行观测模板
```

---

## 最小运行参考（仅供历史查阅）

- **依赖环境**：macOS（依赖 POSIX `fcntl`）、Python `>= 3.10`、`PyYAML >= 6.0`（`pip install -r requirements.txt`）、`zstd`（提供 `zstdcat`）以及已安装的 DeepSeek Harness CLI（`dsh`）。
- **接入示例**：参考 [examples/mcp_config.example.json](./examples/mcp_config.example.json)，将脚本路径替换为本机实际路径。
- **支持的可选环境变量**：

| 环境变量 | 作用 | 默认行为 |
| :--- | :--- | :--- |
| `DSH_BIN` | `dsh` 可执行文件路径 | `PATH` 中查找，回退至 macOS 默认应用包路径 |
| `ZSTDCAT_BIN` | `zstdcat` 路径 | `PATH` 中查找，回退至 `/opt/homebrew/bin/zstdcat` |
| `DSH_DEFAULT_CWD` | 新会话默认工作目录 | `~/Documents/deepseek-harness/default-workspace` |
| `DSH_FALLBACK_CWD` | 兜底工作目录 | `~/.gemini/antigravity/scratch` |
| `DSH_SESSIONS_ROOT` | DSH 会话存档目录 | `~/.dsh/sessions` |
| `DSH_DESKTOP_PATCH_PATH` | Desktop 配置补丁路径 | `~/.dsh/profiles/desktop/cordis.patch.yml` |
| `DSH_HEADLESS_PATCH_PATH` | Headless 配置补丁路径 | `~/.dsh/profiles/headless/cordis.patch.yml` |
| `DSH_LEGACY_SETTINGS_PATH` | 旧版配置路径 | `~/.dsh/settings.yaml` |
| `DSH_PATCH_DIR` | 临时补丁与多实例锁目录 | `<系统临时目录>/agy_dsh_patches` |
| `DSH_MAX_CONCURRENT` | 最大并发槽位数（`1–24`） | `12` |

---

## 开源协议

本项目基于 [MIT License](./LICENSE) 开源归档。
