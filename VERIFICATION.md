# 分叉统计修复 — 修复说明与实测记录

日期：2026-12-05

## 一、问题（老师在 `/stats` 对照回看/分叉开销时发现）

1. **分叉途中重启，已重跑并写成快照的语句没记上。**
   旧实现 `Store.fork()` 先在内存/文件层面把全部语句重放完、所有快照写完，
   最后才一次性插入 `branches / steps / events(FORK, statements_rerun=seq)`。
   中途进程重启：FORK 事件与分支步骤行根本不存在，已完成的重跑条数全部丢失；
   重启后统计看不到中断那次的开销。
2. **未建成的分支被算进历史占用。**
   旧 `stats()` 用 `snapshots_dir.rglob("*.sqlite3")` 全盘扫描累加字节，
   中断分叉留在磁盘上的快照目录（含写了一半的残缺文件）没有任何 `steps`
   登记，却被计入“为历史保留的数据库副本总字节”。

## 二、修复内容

### 1. 逐句耐久的分叉台账与“每次实跑单独计数”（`app/store.py`）

新增三张元数据表（`CREATE TABLE IF NOT EXISTS`，对旧数据卷自动补建，不破坏
既有 `meta.sqlite3`）：

- `fork_attempts`：一次“从某父分支某节点分叉”的目标脚手架，预分配
  `branch_id`（即 `branches/<id>.sqlite3` 与 `snapshots/<id>/` 的目录名），
  记录 `total / done / status(running|completed)`。
- `fork_runs`：每次点击分叉/重试都是一行独立实跑，含 `mode(fresh|resume)`、
  `rerun`（**本次实际重放且完整快照已写出的条数**）、`reused`（复用的完整
  前缀快照数）、`status(running|done|interrupted)`、关联的 FORK 事件。
- `fork_step_ledger`：逐语句台账，`(attempt_id, seq)` 唯一，记录该条的
  action/sql/快照路径与字节、由哪次 run 写出。

记账顺序严格为：**执行语句并提交 → `copy_db` 写出完整快照 → 单个事务内
插入台账、`fork_runs.rerun+1`、`attempts.done=seq`、回写 FORK 事件计数**。
因此任何一句只有在完整快照落盘后才计入；初始种子库→工作库、种子库→
`step_0` 的两次复制从不增加 `rerun`。

`Store.__init__` 新增启动恢复 `_recover_interrupted_runs()`：把数据卷中
残留 `running` 的 run 置为 `interrupted` 并在事件详情追加恢复说明，
**计数原样保留**。用原数据卷重启后，`/api/stats` 与 `/stats` 页面的
“分叉尝试与重试记录”仍能查到中断那次的条数。

### 2. 同节点重试 = 续跑 + 复用，两次实跑都进累计

`POST /api/branches/<pid>/fork/<seq>` 默认查找该 `(父节点, seq)` 最近一个
`running` 的 attempt：

- 无 → 全新 attempt/run（`fresh`），从种子库逐条重放（正常分叉路径不变）。
- 有 → 新建第 `run_index+1` 次 run（`resume`），对台账前缀逐文件
  `PRAGMA quick_check` 校验，得到可安全复用的连续长度 `reuse`；
  用最后一个完整锚点快照（`step_reuse`，`reuse=0` 用种子库）重建工作库，
  丢弃“语句已提交但快照未写完”的尾部，然后只重放 `reuse+1..total`。
  复用快照对应的语句**不计入本次 `rerun`**；中断 run 的条数与续跑 run 的
  条数各自对应一条 FORK 事件，`total_rerun = SUM(events.statements_rerun)`
  自然包含两次实跑。

分叉末尾的正式登记改为**幂等重建**（先删该 `branch_id` 的旧 `steps/branches`
行再插入），兼容“登记到一半被 kill”留下的半登记行；确定性三表比对照旧。
API 响应新增 `rerun / reused / resumed / attempt_total`；请求体传
`"resume": false` 可强制全新分叉。前端 toast 区分“首次重放 N 条”与
“续跑：本次新跑 X 条、复用 Y 条”。

### 3. 历史副本字节改为登记口径（`app/store.py:stats`）

- `snapshot_bytes / snapshot_files` 改为
  `SELECT COALESCE(SUM(snapshot_bytes),0), COUNT(*) FROM steps`
  ——只统计元数据中已登记步骤的完整快照（含各分支 `step_0`）；
  `seed_bytes` 仍是种子库 `seed.sqlite3`；`retained_bytes = snapshot_bytes
  + seed_bytes` 口径不变，旧测试断言保持成立。
- 新增 `orphan_snapshot_bytes / orphan_snapshot_files`：扫描
  `snapshots/` 中路径不在 `steps.snapshot_path` 集合内的 `*.sqlite3`
  （中断残留、半登记尾部、残缺文件），**只提示不计入合计**；`/stats`
  新增“分叉尝试与重试记录”表与 orphan 提示条。

### 4. 快照复制对残缺目标健壮（`app/database.py:copy_db`）

`backup API` 写入一个已存在的损坏/半截目标库会抛 `file is not a database`。
复制前先删除目标及其 `-wal/-shm` 侧车，保证“用本次完整副本覆盖旧文件”的
语义，使快照步骤在任何中断残留上都能重写成功。

### 5. 页面与交付

- `app/templates/stats.html`：新增每次实跑的分叉/重试记录表（时间、父节点、
  方式、本次实跑/总数、复用数、完成/中断状态、台账进度）、orphan 行与提示；
  `app/app.py` 增加 `datetime` 过滤器与 `resume` 参数透传；
  `app/static/app.js` 展示续跑/复用信息并防重复提交。
- `Dockerfile` / `docker-compose.yml` / `requirements.txt` 无需改动
  （仅新增标准库 `os/signal` 用途的故障钩子，无新依赖），仍是
  `docker compose up --build` → http://localhost:8000。
- 新增 `tests/test_fork_recovery.py`（5 个用例，进程内故障钩子模拟中断 +
  新建 Store 模拟同卷重启）与 `scripts/verify_fork_recovery.py`
  （真实子进程 + `DEMO_CRASH_AT` 故障点 + `SIGKILL` + HTTP 全流程实测）。

## 三、实测结果

### 单元/端到端测试：`pytest -v` → **14 passed**

- 原 9 个测试全部保持通过（含 `test_fork_isolation_and_replay` 的
  `FORK==1 / total_rerun==1 / retained == snapshot+seed` 断言）。
- 新增 5 个：快照未写完中断后续跑计数、登记未齐中断后全复用、
  orphan 文件不计字节、同节点多次分叉分别计数、`/stats` 新区块渲染。

### 进程级中断实测：`python3 scripts/verify_fork_recovery.py` → **37/37 检查通过，退出码 0**

脚本在 `/tmp/fork-recovery-verify/` 下为每个场景使用独立数据卷，
服务以 `python3 run.py` 子进程运行（产物含各服务日志与 `result.json`）。

**场景 0 正常分叉（父分支 4 条语句：加学生 S007、加课程 C06、选课、改分 95）**

- 分叉返回 `rerun=4, resumed=false, reused=0, verified=true`；
  `/api/stats`：`total_rerun=4, FORK=4, orphan=0`；子分支 #4 查到
  `["S007","C06",95]`；`/stats` 200 且含新记录区块。
- `docker compose` 同命令的 gunicorn 形态（`python3 -m gunicorn
  --workers 1 --threads 4 run:app`，临时卷）同样验证：`/`、`/stats` 200，
  分叉 `rerun=1/verified=true`，`snapshot_files=4`、
  `retained=143360 = seed 28672 + 4×28672`、`orphan=0`。
- 停止服务并用同一数据卷重启：累计仍为 4，分支仍在列表。

**场景 A 快照未写完（`DEMO_CRASH_AT=snap_partial:3`）**

- 第 3 条语句已提交、快照复制点触发 `SIGKILL`：HTTP 连接被远端关闭，
  子进程返回码 `-9`；磁盘上子分支目录留有 `step_3.sqlite3 = 2064 B`
  （16 B 头 + 2048 B 随机残缺页），`step_0..2` 各 28672 B 完整。
- 不带故障变量、用**同一数据卷**重启后 `/api/stats`：
  唯一 run 为 `mode=fresh, status=interrupted, rerun=2`
  （`attempt_done=2/4`）；`total_rerun=FORK=2`（修复前此处为 0）；
  orphan = 4 文件 / 88080 B（正好是该未登记子分支的全部 4 个文件），
  不计入 `retained`；该未建成分支不出现在首页分支列表；`/stats` 显示中断。
- 同一父节点 `#4` 再次分叉（重试）：返回
  `resumed=true, reused=2, rerun=2, verified=true`（修复 `copy_db`
  覆盖残缺目标后一次成功）；统计 `total_rerun=4`，记录为
  `{1:fresh:("interrupted",2,0), 2:resume:("done",2,2)}`
  ——两次实跑条数都进累计，复用的 2 条不计第二次。
- 完成后 `orphan=0`，子分支节点按钮 5 个（seq 0..4 登记齐全），
  `review/4` 数据为 `S007/C06/95`；再次同卷重启后累计仍 4、回看正确。

**场景 B 步骤未登记齐（`DEMO_CRASH_AT=register_step:2`）**

- 4 条重放与逐句记账全部完成后，在正式 `steps` 登记到第 2 条回放步骤后
  `SIGKILL`（返回码 -9）；磁盘 5 个快照均完整。
- 同卷重启：run `status=interrupted, rerun=4`，`total_rerun=FORK=4`
  （记账在重放阶段逐句落盘，不再依赖末尾登记）；orphan=2
  （`step_3/step_4` 已写但未登记）；半登记分支页面仅有 seq 0..2
  共 3 个分叉按钮。
- 同节点重试：`resumed=true, reused=4, rerun=0, verified=true`
  （4 条台账快照 quick_check 全部通过，全部复用）；累计保持 4
  （第一次实跑 4 + 第二次实跑 0）；登记补齐为 5 个节点、orphan=0、
  `review/4` 正确；再次重启后 `/stats` 仍展示重试记录、累计 4。

最终运行的所有服务日志中无任何 `Traceback`（故障点的 SIGKILL 属预期中断）。

## 四、待补项 / 环境限制

- 本沙箱**没有安装 Docker/containerd 或任何容器运行时**（无 `docker`
  二进制、无 `/var/run/docker.sock`），因此未实际执行
  `docker compose up --build`；已做的替代验证：YAML 解析通过、
  Dockerfile 关键指令核对、用与镜像 CMD 完全一致的 gunicorn 参数在本地
  临时卷跑通页面/API/分叉/统计。请在有 Docker 的机器上首次执行
  `docker compose up --build` 做最终确认（README 第八节同样注明）。
- 中断残留的未登记快照目前只计量提示、不自动删除；如需回收磁盘可再加
  “清理未登记残留”的管理员动作。
- 台账/步骤中的快照路径为绝对路径（沿用既有设计）；数据卷整体迁移到
  其他挂载点时可能需要改为相对路径或做路径重映射。
- 无登录鉴权、整库快照线性占盘、SELECT 500 行上限等为既有刻意限制，未在
  本次范围内变更。
