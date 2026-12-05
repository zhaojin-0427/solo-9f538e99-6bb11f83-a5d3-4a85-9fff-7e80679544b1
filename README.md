# 选课 / 退课 / 改选 SQL 演示平台（Flask + SQLite）

数据库课堂用的多分支 SQL 演示平台：同一份选课样例，老师可以在不同分支上演示
**选课（INSERT）、退课（DELETE）、改选（UPDATE）与查询（SELECT）**，随时回看
每个成功步骤的库状态、从任意节点另开互不影响的分支，并把两个分支上的查询制成
内容固定、可打印的对照讲义。

## 一、启动（Docker Compose）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

数据保存在命名卷 `sqldemo-data`（容器内 `/data`），容器重建后历史、分支、讲义
都保留。停止清理：`docker compose down`（加 `-v` 同时清空数据卷）。

本地无 Docker 时也可直接运行（需要 Python 3.11+）：

```bash
pip install -r requirements.txt
DEMO_DATA_DIR=./data python run.py        # 开发服务器
# 或与容器一致的方式：
gunicorn --bind 0.0.0.0:8000 --workers 1 --threads 4 run:app
```

> 生产/容器固定单 worker + 多线程：分叉与执行依赖进程内锁保证一致性，
> 不要把 worker 数调到大于 1（SQLite 文件库本身也不适合多进程并发写）。

## 二、样例库（内置三表，开启外键）

| 表 | 关键字段 | 约束 |
|---|---|---|
| `student` 学生 | `sno` 学号、`sname`、`sdept`、`grade` | `sno` 主键 |
| `course` 课程 | `cno` 课号、`cname`、`credit`、`cap` | `cno` 主键 |
| `enrollment` 选课 | `sno`、`cno`、`score`（可空） | `(sno,cno)` 联合主键；`sno`、`cno` 分别外键引用学生、课程 |

- 选课必须引用**已存在**的学生和课程（外键约束，违规整句失败回滚）。
- 同一学生不能重复选同一门课（联合主键，违规整句失败回滚）。
- 初始样例：6 名学生、5 门课、9 条选课记录。

## 三、SQL 安全边界

平台只接收**针对样例库的确定性单条** `SELECT / INSERT / UPDATE / DELETE`：

1. 只允许一条语句（出现语句分隔分号即拒绝），句首必须是四种动作之一。
2. SQLite 授权器限制只能访问 `student/course/enrollment` 三表，
   访问 `sqlite_master` 或其他表直接拒绝；DDL、ATTACH、PRAGMA、触发器等一律拒绝。
3. 关键字层拦截复合/非确定性写法：`WITH/UNION/INTERSECT/EXCEPT/JOIN`、
   `RANDOM()/CURRENT_TIMESTAMP/...`、`LOAD_EXTENSION` 等。
   （单子句内、只涉及三表的普通子查询允许，因其确定性且为单条语句。）
4. 每条语句包在 `BEGIN IMMEDIATE ... COMMIT/ROLLBACK` 事务中；
   任何错误都整句回滚，**部分变更一并撤销，本分支停在上一成功步，不产生新步骤**。
5. SELECT 结果最多保留 500 行（超出标记截断），随成功步骤一并冻结。

## 四、分支、回看与快照模型

- 每个分支有独立工作库 `data/branches/<分支id>.sqlite3`。
- **每个成功步骤**在 `data/snapshots/<分支id>/step_<序号>.sqlite3` 保留一份完整
  数据库快照（用 sqlite backup API 一致性复制，WAL 合并为单文件）。
- **回看**：直接以只读方式打开该节点快照，**实际重跑语句数 = 0**，展示三表数据
  与该步骤冻结的查询结果，不改动任何分支。
- **分叉**：从样例种子库出发，在新分支上**逐条重放**父分支到目标节点的全部语句，
  每步重新留快照；重放完成后与父分支同序号快照做三表数据比对（确定性校验），
  页面与统计中显示本次实际重跑的语句条数。
- 分支之间库文件完全独立，后续改动互不影响。
- **统计页 `/stats`** 显示：
  - 回看/分叉时实际重跑的语句数（按 REVIEW/FORK/EXECUTE/HANDOUT 分类 + 总数 + 事件流）；
  - 为历史保留的数据库副本总字节数（种子库 + 全部快照，附文件数；工作库单列，不计入历史副本）。

## 五、对照讲义

- 在 `/handouts` 从**两个不同分支**各选一个 `SELECT` 步骤，填写标题生成讲义。
- 讲义在生成时刻把 SQL 与查询结果**冻结拷贝**进元数据库；之后任何分支上的演示
  改动都不会改变讲义（页面字节级不变，已由测试覆盖）。
- 讲义详情页提供“打印 / 另存 PDF”按钮，带打印样式（导航隐藏、表格加框）。

## 六、测试

```bash
pip install -r requirements.txt
pytest -v
```

9 个测试覆盖：种子数据、主键/外键约束、失败语句回滚与续写、SQL 安全边界、
查询结果冻结、分叉重放与隔离、讲义规则与内容固定、字节统计口径。

## 七、目录结构

```
app/
  constants.py   # 表结构、样例数据、关键字策略
  database.py    # 连接、授权器、语句校验、事务执行、快照复制
  store.py       # 元数据库、分支/步骤/事件/讲义、分叉重放、统计
  app.py         # Flask 路由（页面 + JSON API）
  templates/     # Jinja 模板（含讲义打印样式）
  static/        # CSS / 原生 JS
tests/           # pytest 端到端测试
run.py           # 入口（python run.py 或 gunicorn run:app）
Dockerfile, docker-compose.yml, requirements.txt
```

## 八、已知限制 / 待补事项

- 本环境无 Docker 守护进程，镜像未在本机实际构建，仅校验了 compose 语法与
  gunicorn 启动路径；首次 `docker compose up --build` 需在有 Docker 的机器上验证。
- 无登录鉴权，定位为课堂内网演示工具；暴露公网前需加认证。
- 快照为整库复制，长分支会线性占用磁盘（当前样例库单快照约 28 KB）；
  如需大规模使用可改为页级增量或定期压缩。
- SELECT 上限 500 行；不支持存储过程、多语句脚本与 DDL（按需求刻意限制）。
