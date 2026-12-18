# Agent Bridge 优化实施与验收

本次改动基于 Bai-Black/Agent-Bridge 的 `50f154f21fb7df37aaf65dfa0883a8b771e91911`。可直接使用源码目录，或在独立环境安装构建出的 wheel。本报告记录部署前的验收结果。安装包沿用项目版本 0.1.0，核对文件时请使用 SHA-256。

## 使用路径

在本地克隆仓库中，用项目虚拟环境执行下面的检查。CLI 的 doctor 只检查本机发现结果，MCP 上的 backend_status 才能确认当前连接。若希望新任务由 Hub 承接，先起 serve，再重连宿主。原 local 连接上的任务保留在那里完成。

```powershell
uv run --no-sync agent-bridge doctor
uv run --no-sync agent-bridge doctor --backend require-hub
uv run --no-sync agent-bridge call list_agents --probe fast --quota skip
```

协议 v2 的接口、参数和回退规则见源码内 HUB.zh-CN.md 和 HUB.md。使用短任务时选择 response_view=compact，长任务首次派发就带 UUID。需要脚本可靠退出码时使用 ask --strict-exit，完整文件导出加 --output。重连后先 lookup_request，再按原编号 wait。等待被中断时不自动重派。

## 已实施与核验范围

| 批次 | 结果 | 主要证据 |
|---|---|---|
| A | 严格退出码、JSON、分页完整性与原子导出，界面保留分页与处理切换，诊断、后端选择及请求号找回 | test_optimization、test_request_id、test_dashboard、dashboard_ui.test.cjs、test_packaging |
| B | 独立 Hub 只读守候，连接丢失后有界重试，单任务事件和批次文件 | bench_observer、安装包端到端测试、test_observer_read_retry_and_no_dispatch |
| C | 独立 TaskReader、任务级活动、版本化正文和稀疏索引、完整变更附件与来源查询 | 50 次 Local 和 50 次 Hub、153 个生成物、250 个报告路径、中文与 emoji、跨页脱敏 |
| D | 快速命令发现、单代理深查、额度模式、账号代次与管理员失效入口 | 11 个代理各 30 次冷热测量、A→B→A、旧查询晚到、端点限制测试 |
| E | wait_any 游标、整批授权、终态通知队列、分级回调、增量界面 | 同步完成、取消观察、重启或过期游标、混合权限、签名与重试测试 |
| F | review/v1、按 ID 和严重度查询、引用完整性、会话恢复状态、严格续接、累计用量去重 | 结构化样本、无效报告拒绝、ACP 模拟进程重建、用量与附件缺失测试 |
| G | 首次落盘等待移出派发锁，保留持久化裁决。隔离比较 JSON 和 SQLite，保持 JSON 为默认 | 200 条保留记录，8 路并发，单 Hub 和双进程，隔离导入导出与所有权测试 |

## 效率实测

下表比较基线与显式选择的精简模式。服务层以紧凑 JSON 的 UTF-8 字节计量。基准使用合成输入和 fake 适配器，不消费真实模型调用。

| 指标 | 优化前 | 优化后 |
|---|---:|---:|
| 运行态单次响应 | 751 B | 121 B |
| 50 次运行态查询读取会话尾部 | 50 次 | 0 次 |
| 153 个生成物与长中文正文的终态 | 12,653 B | 664 B |
| 26,000 字、13 页正文以外的开销 | 87,713 B | 4,292 B |
| 安装包短任务 MCP 终态封装 | 未同口径测量 | 1,124 B |
| 11 个代理的快速发现 P95 | 未同口径测量 | 冷 99.859 ms，热 0.150 ms |

冷态从重载配置和创建 Registry 开始，热态使用同一进程内缓存。未包含 Python 启动、宿主界面或实际认证。正文逐字重组成功。固定审查样本的 1 项 P0 与 1 项 P1 均保留，六种不合规报告均拒绝放行。此处验证协议和解析，不能推断模型发现真实缺陷的能力。

在隔离 Hub 长测中，190 秒任务的第一次观察以 180 秒预算退出，命令累计耗时 181.91 秒，含解释器启动。按同一编号接回后总耗时 190.20 秒。590 和 620 秒任务分别在 590.22、620.22 秒结束，正常事件各 107 B。长测发生在 CLI 启动优化前。最终 wheel 另外通过真实回环 HTTP、MCP SDK 与 CLI 联调，验证请求重用、回执、两个任务的批次、中文和 emoji 文件导出。单次等待 stderr 为 0 B。

| 写入与加锁 P95 | 单实例 | 双实例进程 1 | 双实例进程 2 |
|---|---:|---:|---:|
| JSON | 37.177 ms | 96.902 ms | 86.059 ms |
| SQLite 隔离原型 | 42.846 ms | 24.532 ms | 39.790 ms |

缩短锁占用前的双实例 JSON 一轮达 127.454 和 106.417 ms，因此验证了 SQLite 原型。调整后连续两轮均低于 100 ms，最新一轮接近界限。当前保留 JSON，SQLite 没有接入生产切换。原型只面向隔离副本，验证后续迁移前仍需停写排空、备份、核对在途记录和回滚增量。

## 质量门槛

- Windows Python 3.12 严格警告模式通过 1,074 项，跳过 1 项 POSIX 信号测试，耗时 142.13 秒。此前异步管道清理警告已消失。
- Ubuntu WSL Python 3.14 通过 1,072 项，跳过 3 项，耗时 105.79 秒。跳过项为两项 Windows 专属场景和依赖 uv 的构建检查。构建检查已在 Windows 通过。
- Node 仪表盘 10 项通过，与 pytest 内调用的前端测试存在重叠。Ruff、mypy（58 个源文件）、git diff --check 通过。

复验命令如下。长时脚本运行约 10 分 20 秒。bench_context.py 属于旧提交基线，改造后对比使用 bench_release.py。

```powershell
uv sync --frozen --extra dev --python 3.12
uv run --no-sync ruff check .
uv run --no-sync mypy
uv run --no-sync pytest -q -rs -W error::pytest.PytestUnraisableExceptionWarning
node --test tests/dashboard_ui.test.cjs
uv run --no-sync python plans/bench_release.py
uv run --no-sync python plans/bench_observer.py
uv build --wheel
```

## 上线边界

- 未实测外部宿主的 180 秒强制断开、后台通知时刻、模型实际唤醒次数、计费与真实上下文注入量。未默认启用宿主后台唤醒。仅观察 CLI 的时间与字节不能证明宿主行为。
- 账号在同一配置内切换，特别是系统钥匙串内切换时，需要 Cockpit 持锁对每个实例执行 invalidate_quota。工作区观察不能证明写入者。独立 worktree、只读沙箱和宿主调度留在 Harness。
- 历史附件无法补回已丢弃的路径。旧记录缺少任务边界时请查看原会话日志。部分提供方只返回会话标识，无法证明完整上下文保留。审查 verification 始终需要独立核验。
- 生产回退可先切回 standard 与单任务等待。已创建的事件订阅和新版附件由当前版本处理完毕后再切换程序。未执行线上存储格式迁移。

安装包 SHA-256 为 `CABCB21ED5A9AE75C3EAAF505FB44CAEE07DCFF4CAF93F40EA344C2AF80E9B3B`。
