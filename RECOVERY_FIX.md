# 恢复流程修复说明与实测报告

日期：2026-11-26

## 一、问题复现（修复前）

1. **全终态作业永久“中断”**：runner 在每篇文档都写完终态、但还没写作业终态时
   被 kill，重启恢复无条件把 `running → interrupted`；之后
   `POST /jobs/{id}/resume` 见无 pending 文档就直接返回旧状态，作业一直显示
   `interrupted`。旧版本已经落库为 `interrupted` 的行，再次启动也不会被扫描修复。
2. **缩批写入撕裂**：OOM 后的三件事——逐篇 `mark_succeeded`、
   `release_to_pending`、`update_current_batch_size`——是三个独立自动提交。
   在它们之间退出，会留下“剩余文档已 pending、批大小仍是缩批前的 4”等撕裂组合，
   重启后续跑可能仍按旧的大批大小派发。

复现脚本（修复前实测）：全终态 + `running` 经一次 `reset_stale_work()` 变
`interrupted`，再执行一次恢复仍是 `interrupted`。

## 二、修复内容

| 位置 | 改动 |
| --- | --- |
| `app/db.py` | 新增 `settle_oom_batch()`：在单个 `BEGIN IMMEDIATE` 事务内一起写“部分成功 + 剩余退回 pending + 新批大小”，异常整体 ROLLBACK。 |
| `app/db.py` | 新增 `recover_after_restart()`：先把孤儿 `processing → pending`，再逐个非终态作业核对文档——全部终态则按失败数恢复 `completed` / `completed_with_failures`（`finished_at` 用 `COALESCE` 保留）；仍有未完成且原状态为 `running` 才置 `interrupted`。可愈合旧库中已卡住的 `interrupted`/`error`/`running`/`pending` 行。 |
| `app/db.py` | 新增 `reconcile_job_completion()`：resume / 查询时对单个作业做同样的终态核对。 |
| `app/db.py` | `reset_stale_work()` 保留原 `(reset_docs, interrupted_jobs)` 二元返回（旧测试/调用方不破坏），内部改调新恢复逻辑；报告另含 `completed_jobs`。 |
| `app/runner.py` | OOM 缩批改调原子 `settle_oom_batch()`；普通整批成功仍逐篇独立提交（写到一半留下完整前缀，重启从最近完整一篇继续）；终态判定统一用 `completion_status()`。 |
| `app/main.py` | lifespan 使用 `recover_after_restart()`，`/health` 增加 `completed_jobs` 计数；resume 在“无 pending/processing”时先核对并返回真实完成状态；`GET /jobs/{id}` 序列化前也做一次只读路径上的核对，页面不会再显示永久中断。 |
| `app/faults.py`（新增） | 仅由环境变量启用的定点 `os._exit(137)` 崩溃钩子，供真实杀进程自测；不设环境变量时完全无行为。 |
| `tests/test_recovery.py`（新增，16 个用例） | 原子提交/回滚、四种陈旧状态 × 有无失败的愈合、旧库 `interrupted` 二次启动愈合、按恢复批大小派发、半结算前缀续跑、HTTP resume 不增派发、lifespan 修复旧库文件。 |
| `scripts/crash_recovery_selftest.py`（新增） | 起真实 uvicorn 子进程，在 4 个写入点硬退出后重启核对（见下）。 |

未改 schema，旧 SQLite 库文件可直接打开使用（“旧库也适用”）。

## 三、实测结果

环境：Linux 容器，Python 3.11.2，`fastapi==0.165.0` / `uvicorn==0.54.0` /
`pytest 9.2.0`（依赖装在临时 `PYTHONUSERBASE`）。

1. **单元/接口/并发/恢复测试**：`python -m pytest -q` →
   **37 passed**（原 21 个全部保持通过 + 新增 16 个恢复用例）。
2. **原有端到端**：`python scripts/selftest.py all` → 三个场景全过，包括
   SIGKILL 重启、8 并发 resume 仅 1 个启动、终态文档零重派、16 篇无重复派发。
3. **定点崩溃自测**：`python scripts/crash_recovery_selftest.py` → 4 个真实
   子进程崩溃场景全部 PASS：
   - **缩批事务 COMMIT 前退出**：重开库后批大小仍 4、首批 4 篇仍 `processing`
     （复合写入整体回滚，无撕裂）；重启重置 4 篇 → `interrupted` → resume 后
     demo 仍达成 7 成功 / 1 失败、批大小 1；重复 resume 返回
     `completed_with_failures`，派发数不变。
   - **缩批 COMMIT 后退出**：库里已是 `current_batch_size=2`、seq0/1
     `succeeded`、seq2/3 `pending`；重启后 resume 的新批次每批 ≤2，
     seq0/1 全程仅 1 条派发记录（零重派）。
   - **逐篇全部处理完、作业结算前退出**：2 成功 1 失败已落库、job 仍
     `running/finished_at=NULL`；再用 sqlite 改成旧库常见的 `interrupted`，
     新进程启动即愈合（health `completed_jobs=1`），GET 返回
     `completed_with_failures`；两次 resume 均返回该完成态，派发流水恒为 3 条。
   - **逐篇结算写到一半退出**：恰好前 2 篇 `succeeded`、同批后 2 篇
     `processing`；重启重置 2 篇后续跑，6 篇全成功，前 2 篇零重派、
     孤儿 2 篇各重派一次、未认领 2 篇各派发一次。
4. **容器命令等价验证**：按 Dockerfile 的 CMD
   （`uvicorn app.main:app --host 127.0.0.1 --port … --workers 1`）实起服务，
   `/docs` 返回 Swagger HTML 200，`/openapi.json` 含
   `/jobs/{id}`、`/resume`、`/dispatches`；并实测篡改全终态作业为
   `interrupted` 后 GET 自愈为 `completed`、两次 resume 均 `completed`
   且派发数恒为 2。
5. `ruff check app scripts tests` → All checks passed。

## 四、未完成项 / 限制

- 本沙箱内没有 `docker` CLI、`/var/run/docker.sock`，进程能力集
  `CapEff=0`，无法在此实际执行 `docker compose up --build`；
  `docker-compose.yml` 已通过 YAML 解析与字段核对，镜像内启动命令已用相同
  锁定依赖等价跑通。需在有 Docker 的机器上做一次真实 build/up 终验。
- 崩溃钩子（`app/faults.py`）是测试设施，靠环境变量启用；生产 Compose
  不设置这些变量，钩子完全不触发。如不需要可在后续版本移除该文件及
  runner/db 中的 3 处 `maybe_crash` / `note_success_mark` 调用点，不影响功能。
- 既有边界不变：`failed` 是终态，普通 resume 不重试失败篇；缩批只减不增；
  服务仍按单实例单 worker 交付（跨进程防重复派发由原子认领事务保证）。
