"""元数据存储：分支、步骤、事件、讲义；分叉重放、崩溃恢复与统计。

分叉记账口径（修复“途中重启丢计数 / 未建成分支占历史字节”）：

* 每次分叉（含中断后的重试续跑）都是一条独立的 ``fork_runs`` + FORK 事件，
  单独计数；累计重跑 = 所有实跑事件的 ``statements_rerun`` 之和。
* 一条语句只有在“已实际重放 **且** 完整快照已写出并耐久登记”后才计入本次
  实跑条数；初始种子库复制（工作库与 step_0 快照）一律不计。
* 中断后用同一数据卷重启，``fork_runs``/事件里仍保留中断那次的已完成条数；
  从同一节点重试会复用中断前已完整写出的前缀快照（逐文件校验），复用部分
  不计入新一次实跑，只续跑剩余语句；两次实跑条数都进入累计。
* 历史副本字节只按元数据库中已登记的 ``steps.snapshot_bytes`` 汇总（种子库
  另计）；磁盘上存在但步骤未登记的中断残留文件只作 orphan 提示，不计入
  历史副本占用。
"""
from __future__ import annotations

import json
import os
import signal
import sqlite3
import threading
import time
import uuid
from pathlib import Path

from .constants import META_DB, SEED_DB, SNAPSHOTS_DIR, BRANCHES_DIR, TABLES, data_dir
from .database import (
    SQLError,
    QueryResult,
    connect,
    copy_db,
    dump_tables,
    execute_statement,
    init_sample_db,
)

META_SCHEMA = """
CREATE TABLE IF NOT EXISTS branches (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    parent_branch_id TEXT,
    fork_from_seq INTEGER,
    source_rerun_count INTEGER NOT NULL DEFAULT 0,
    replay_verified INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS steps (
    id TEXT PRIMARY KEY,
    branch_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    action TEXT NOT NULL,
    sql TEXT NOT NULL,
    changes INTEGER NOT NULL DEFAULT 0,
    query_json TEXT,
    snapshot_path TEXT NOT NULL,
    snapshot_bytes INTEGER NOT NULL,
    origin TEXT NOT NULL DEFAULT 'live',
    created_at REAL NOT NULL,
    UNIQUE (branch_id, seq)
);
CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    branch_id TEXT,
    step_id TEXT,
    statements_rerun INTEGER NOT NULL DEFAULT 0,
    detail TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS handouts (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS handout_items (
    id TEXT PRIMARY KEY,
    handout_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    branch_id TEXT NOT NULL,
    branch_name TEXT NOT NULL,
    step_seq INTEGER NOT NULL,
    sql TEXT NOT NULL,
    query_json TEXT NOT NULL
);
-- 分叉尝试：一次“从某父分支某节点分叉”的目标脚手架（branch_id 预分配，
-- 也是 snapshots/<branch_id> 与 branches/<branch_id>.sqlite3 的目录名）。
-- 进程在重放/登记途中死亡后，该行与进度仍在数据卷中，可被重启恢复/续跑。
CREATE TABLE IF NOT EXISTS fork_attempts (
    id TEXT PRIMARY KEY,
    branch_id TEXT NOT NULL UNIQUE,
    parent_branch_id TEXT NOT NULL,
    fork_from_seq INTEGER NOT NULL,
    name TEXT NOT NULL,
    total INTEGER NOT NULL,
    done INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'running',  -- running | completed
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    completed_at REAL
);
-- 分叉实跑记录：每次点击/重试都是一行，单独计数。
-- rerun = 本次实际重放且完整快照已写出的条数（复用的前缀快照不计）。
CREATE TABLE IF NOT EXISTS fork_runs (
    id TEXT PRIMARY KEY,
    attempt_id TEXT NOT NULL,
    run_index INTEGER NOT NULL,
    mode TEXT NOT NULL,               -- fresh（全新重放）| resume（重试续跑，复用前缀）
    rerun INTEGER NOT NULL DEFAULT 0,
    reused INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'running',  -- running | done | interrupted
    event_id TEXT,
    started_at REAL NOT NULL,
    finished_at REAL,
    UNIQUE (attempt_id, run_index)
);
-- 逐语句耐久台账：seq 为新分支上的步骤序号（1..total）。
-- 有一行即代表该条已实际重放、完整快照已落盘并通过记账。
CREATE TABLE IF NOT EXISTS fork_step_ledger (
    attempt_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    run_id TEXT NOT NULL,
    action TEXT NOT NULL,
    sql TEXT NOT NULL,
    snapshot_path TEXT NOT NULL,
    snapshot_bytes INTEGER NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (attempt_id, seq)
);
"""


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


class Store:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        # 测试用故障钩子：hook(point: str, seq: int | None)，可抛异常模拟硬中断。
        # 生产路径不设置；实测脚本通过环境变量 DEMO_CRASH_AT 触发 SIGKILL。
        self.crash_hook = None
        self.root = data_dir()
        self.meta_path = self.root / META_DB
        self.seed_path = self.root / SEED_DB
        self.branches_dir = self.root / BRANCHES_DIR
        self.snapshots_dir = self.root / SNAPSHOTS_DIR
        self.branches_dir.mkdir(parents=True, exist_ok=True)
        self.snapshots_dir.mkdir(parents=True, exist_ok=True)
        self._init_meta()
        self._init_seed_and_main_branch()
        self._recover_interrupted_runs()

    # ------------------------------------------------------------------
    # 崩溃恢复 / 故障注入
    # ------------------------------------------------------------------
    def _recover_interrupted_runs(self) -> None:
        """进程重启后把上次未跑完的 run 标记为 interrupted。

        计数以 events.statements_rerun / fork_runs.rerun 的耐久值为准，
        中断那次已完成的条数不会丢失；attempt 仍为 running，可从同一节点续跑。
        """
        conn = self._meta_conn()
        try:
            rows = conn.execute(
                "SELECT id, event_id, rerun FROM fork_runs "
                "WHERE status='running'").fetchall()
            for r in rows:
                conn.execute(
                    "UPDATE fork_runs SET status='interrupted', finished_at=? "
                    "WHERE id=? AND status='running'",
                    (time.time(), r["id"]))
                if r["event_id"]:
                    conn.execute(
                        "UPDATE events SET detail = detail || ? WHERE id=?",
                        (f"｜重启恢复：该次实跑中断，已耐久记录 {r['rerun']} 条"
                         f"（均已实际重跑并写出完整快照）；可从同一节点重试续跑",
                         r["event_id"]))
        finally:
            conn.close()

    def _fault_matches(self, point: str, seq: int | None) -> bool:
        """环境变量故障规格是否命中当前点（供真实子进程 SIGKILL 实测）。"""
        spec = os.environ.get("DEMO_CRASH_AT", "").strip()
        if not spec:
            return False
        where, _, arg = spec.partition(":")
        if where != point:
            return False
        return not arg or seq is None or int(arg) == seq

    def _fault(self, point: str, seq: int | None = None) -> None:
        """在一致性点模拟硬重启：测试钩子抛异常，否则 SIGKILL 自身进程。"""
        hook = getattr(self, "crash_hook", None)
        if hook is not None:
            hook(point, seq)
            return
        if self._fault_matches(point, seq):
            os.kill(os.getpid(), signal.SIGKILL)

    def _write_partial_snapshot_file(self, snap: Path) -> None:
        """制造一个“复制到一半”的残缺快照文件（贴近硬重启现场）。"""
        snap.parent.mkdir(parents=True, exist_ok=True)
        with open(snap, "wb") as f:
            f.write(b"SQLite format 3\x00")
            f.write(os.urandom(2048))
            f.flush()
            os.fsync(f.fileno())

    @staticmethod
    def _snapshot_intact(path: Path) -> bool:
        """只读校验快照文件是完整可打开的 SQLite 库（不改变其日志模式）。"""
        if not path.is_file() or path.stat().st_size < 1024:
            return False
        uri = f"file:{path}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=10)
        try:
            row = conn.execute("PRAGMA quick_check;").fetchone()
            return bool(row) and str(row[0]).lower() == "ok"
        except sqlite3.Error:
            return False
        finally:
            conn.close()

    def _find_running_attempt(self, conn: sqlite3.Connection,
                               parent_id: str, seq: int) -> sqlite3.Row | None:
        return conn.execute(
            "SELECT * FROM fork_attempts WHERE parent_branch_id=? "
            "AND fork_from_seq=? AND status='running' "
            "ORDER BY created_at DESC LIMIT 1",
            (parent_id, seq)).fetchone()

    def _reuse_prefix_length(self, conn: sqlite3.Connection,
                             attempt_id: str, done: int) -> int:
        """返回可安全复用的连续完整前缀长度（逐文件 quick_check 校验）。"""
        reuse = 0
        for i in range(1, done + 1):
            row = conn.execute(
                "SELECT snapshot_path FROM fork_step_ledger "
                "WHERE attempt_id=? AND seq=?", (attempt_id, i)).fetchone()
            if row is None or not self._snapshot_intact(Path(row["snapshot_path"])):
                break
            reuse = i
        return reuse

    # ------------------------------------------------------------------
    # 初始化
    # ------------------------------------------------------------------
    def _meta_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.meta_path), timeout=30, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    def _init_meta(self) -> None:
        conn = self._meta_conn()
        try:
            conn.executescript(META_SCHEMA)
        finally:
            conn.close()

    def _init_seed_and_main_branch(self) -> None:
        """首次启动时建样例库与主分支（幂等）。"""
        with self.lock:
            if not self.seed_path.exists():
                init_sample_db(self.seed_path)
            conn = self._meta_conn()
            try:
                row = conn.execute(
                    "SELECT COUNT(*) AS n FROM branches").fetchone()
                if row["n"] == 0:
                    bid = _new_id("br")
                    now = time.time()
                    conn.execute(
                        "INSERT INTO branches (id, name, parent_branch_id, "
                        "fork_from_seq, created_at) VALUES (?, ?, NULL, NULL, ?)",
                        (bid, "主分支", now))
                    # 主分支工作库 = 样例库副本
                    working = self._branch_db(bid)
                    copy_db(self.seed_path, working)
                    # 初始节点快照（seq=0）
                    snap = self._snapshot_path(bid, 0)
                    size = copy_db(self.seed_path, snap)
                    conn.execute(
                        "INSERT INTO steps (id, branch_id, seq, action, sql, "
                        "snapshot_path, snapshot_bytes, origin, created_at) "
                        "VALUES (?, ?, 0, 'INIT', '', ?, ?, 'seed', ?)",
                        (_new_id("st"), bid, str(snap), size, now))
            finally:
                conn.close()

    # ------------------------------------------------------------------
    # 路径
    # ------------------------------------------------------------------
    def _branch_db(self, branch_id: str) -> Path:
        return self.branches_dir / f"{branch_id}.sqlite3"

    def _snapshot_path(self, branch_id: str, seq: int) -> Path:
        d = self.snapshots_dir / branch_id
        d.mkdir(parents=True, exist_ok=True)
        return d / f"step_{seq}.sqlite3"

    # ------------------------------------------------------------------
    # 查询辅助
    # ------------------------------------------------------------------
    def list_branches(self) -> list[sqlite3.Row]:
        conn = self._meta_conn()
        try:
            return conn.execute(
                "SELECT b.*, "
                "(SELECT COUNT(*) FROM steps s WHERE s.branch_id=b.id "
                "AND s.action != 'INIT') AS step_count, "
                "(SELECT MAX(seq) FROM steps s WHERE s.branch_id=b.id) AS max_seq "
                "FROM branches b ORDER BY b.created_at").fetchall()
        finally:
            conn.close()

    def get_branch(self, branch_id: str) -> sqlite3.Row:
        conn = self._meta_conn()
        try:
            row = conn.execute(
                "SELECT * FROM branches WHERE id=?", (branch_id,)).fetchone()
            if not row:
                raise SQLError("分支不存在。")
            return row
        finally:
            conn.close()

    def list_steps(self, branch_id: str) -> list[sqlite3.Row]:
        conn = self._meta_conn()
        try:
            return conn.execute(
                "SELECT * FROM steps WHERE branch_id=? ORDER BY seq",
                (branch_id,)).fetchall()
        finally:
            conn.close()

    def get_step(self, branch_id: str, seq: int) -> sqlite3.Row:
        conn = self._meta_conn()
        try:
            row = conn.execute(
                "SELECT * FROM steps WHERE branch_id=? AND seq=?",
                (branch_id, seq)).fetchone()
            if not row:
                raise SQLError("该节点不存在。")
            return row
        finally:
            conn.close()

    @staticmethod
    def step_query(row: sqlite3.Row) -> dict | None:
        if row["query_json"]:
            return json.loads(row["query_json"])
        return None

    # ------------------------------------------------------------------
    # 执行一条语句（成功才落步骤；失败回滚，分支停在上一成功步）
    # ------------------------------------------------------------------
    def execute_step(self, branch_id: str, sql: str) -> dict:
        with self.lock:
            branch = self.get_branch(branch_id)
            working = self._branch_db(branch_id)
            if not working.exists():
                raise SQLError("分支工作库缺失，请联系管理员。")
            conn = connect(working, authorizer=True)
            try:
                outcome = execute_statement(conn, sql)
            finally:
                conn.close()

            meta = self._meta_conn()
            try:
                last_seq = meta.execute(
                    "SELECT MAX(seq) AS m FROM steps WHERE branch_id=?",
                    (branch_id,)).fetchone()["m"]
                seq = (last_seq or 0) + 1
                snap = self._snapshot_path(branch_id, seq)
                size = copy_db(working, snap)
                now = time.time()
                step_id = _new_id("st")
                query_json = (json.dumps(outcome.query.to_jsonable(),
                                         ensure_ascii=False)
                              if outcome.query else None)
                meta.execute(
                    "INSERT INTO steps (id, branch_id, seq, action, sql, "
                    "changes, query_json, snapshot_path, snapshot_bytes, "
                    "origin, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, "
                    "'live', ?)",
                    (step_id, branch_id, seq, outcome.action, sql.strip(),
                     outcome.changes, query_json, str(snap), size, now))
                meta.execute(
                    "INSERT INTO events (id, kind, branch_id, step_id, "
                    "statements_rerun, detail, created_at) VALUES "
                    "(?, 'EXECUTE', ?, ?, 0, ?, ?)",
                    (_new_id("ev"), branch_id, step_id,
                     f"{outcome.action} 成功", now))
                return {
                    "seq": seq,
                    "action": outcome.action,
                    "changes": outcome.changes,
                    "query": outcome.query.to_jsonable() if outcome.query else None,
                    "snapshot_bytes": size,
                }
            finally:
                meta.close()

    # ------------------------------------------------------------------
    # 回看节点：直接打开历史快照，不重跑任何语句
    # ------------------------------------------------------------------
    def review(self, branch_id: str, seq: int) -> dict:
        with self.lock:
            self.get_branch(branch_id)
            step = self.get_step(branch_id, seq)
            snap = Path(step["snapshot_path"])
            conn = connect(snap)
            try:
                tables = dump_tables(conn)
            finally:
                conn.close()
            meta = self._meta_conn()
            try:
                now = time.time()
                meta.execute(
                    "INSERT INTO events (id, kind, branch_id, step_id, "
                    "statements_rerun, detail, created_at) VALUES "
                    "(?, 'REVIEW', ?, ?, 0, ?, ?)",
                    (_new_id("ev"), branch_id, step["id"],
                     f"回看节点 #{seq}（直接读快照，重跑 0 条）", now))
            finally:
                meta.close()
            return {
                "step": dict(step),
                "query": self.step_query(step),
                "tables": {k: v.to_jsonable() for k, v in tables.items()},
                "rerun": 0,
            }

    # ------------------------------------------------------------------
    # 当前工作库状态
    # ------------------------------------------------------------------
    def current_state(self, branch_id: str) -> dict:
        with self.lock:
            self.get_branch(branch_id)
            working = self._branch_db(branch_id)
            conn = connect(working)
            try:
                tables = dump_tables(conn)
            finally:
                conn.close()
            return {k: v.to_jsonable() for k, v in tables.items()}

    # ------------------------------------------------------------------
    # 从某节点分叉：在新分支上从种子库重放 1..seq，逐句留快照。
    # 进度逐句耐久记账；中断重启后可从同一节点重试并复用完整前缀快照。
    # ------------------------------------------------------------------
    def fork(self, branch_id: str, seq: int, name: str,
             *, allow_resume: bool = True) -> dict:
        with self.lock:
            parent = self.get_branch(branch_id)
            if seq < 0:
                raise SQLError("节点序号非法。")
            parent_steps = self.list_steps(branch_id)
            live_steps = [s for s in parent_steps if s["action"] != "INIT"]
            if seq > len(live_steps):
                raise SQLError("分叉节点超出分支长度。")
            clean_name = (name or "").strip()
            if not clean_name:
                raise SQLError("分支名称不能为空。")
            to_replay = live_steps[:seq]
            total = len(to_replay)

            meta = self._meta_conn()
            replay_conn: sqlite3.Connection | None = None
            try:
                attempt = (self._find_running_attempt(meta, branch_id, seq)
                           if allow_resume else None)

                if attempt is None:
                    # ---------- 首次分叉：预分配分支脚手架 ----------
                    now = time.time()
                    attempt_id = _new_id("fa")
                    new_bid = _new_id("br")
                    run_id = _new_id("fr")
                    event_id = _new_id("ev")
                    meta.execute(
                        "INSERT INTO fork_attempts (id, branch_id, parent_branch_id, "
                        "fork_from_seq, name, total, done, status, created_at, "
                        "updated_at) VALUES (?,?,?,?,?,?,0,'running',?,?)",
                        (attempt_id, new_bid, branch_id, seq, clean_name,
                         total, now, now))
                    meta.execute(
                        "INSERT INTO events (id, kind, branch_id, step_id, "
                        "statements_rerun, detail, created_at) VALUES "
                        "(?, 'FORK', ?, NULL, 0, ?, ?)",
                        (event_id, new_bid,
                         f"从分支「{parent['name']}」#{seq} 首次分叉：计划逐条重放 "
                         f"{total} 条（初始库复制不计入重跑）", now))
                    meta.execute(
                        "INSERT INTO fork_runs (id, attempt_id, run_index, mode, "
                        "rerun, reused, status, event_id, started_at) "
                        "VALUES (?, ?, 1, 'fresh', 0, 0, 'running', ?, ?)",
                        (run_id, attempt_id, event_id, now))
                    mode = "fresh"
                    reuse = 0
                    run_rerun = 0
                    # 初始库复制与 step_0 初始快照：属于种子复制，不计重跑
                    new_working = self._branch_db(new_bid)
                    copy_db(self.seed_path, new_working)
                    snap0 = self._snapshot_path(new_bid, 0)
                    size0 = copy_db(self.seed_path, snap0)
                else:
                    # ---------- 同一节点重试：续跑中断的尝试，单独记一次实跑 ----------
                    now = time.time()
                    attempt_id = attempt["id"]
                    new_bid = attempt["branch_id"]
                    total = attempt["total"]
                    run_index = meta.execute(
                        "SELECT COALESCE(MAX(run_index),0)+1 AS n FROM fork_runs "
                        "WHERE attempt_id=?", (attempt_id,)).fetchone()["n"]
                    run_id = _new_id("fr")
                    event_id = _new_id("ev")
                    meta.execute(
                        "UPDATE fork_attempts SET name=?, updated_at=? WHERE id=?",
                        (clean_name, now, attempt_id))
                    # 复用中断前已完整写出、且校验完好的连续前缀快照
                    reuse = self._reuse_prefix_length(meta, attempt_id, attempt["done"])
                    meta.execute(
                        "INSERT INTO events (id, kind, branch_id, step_id, "
                        "statements_rerun, detail, created_at) VALUES "
                        "(?, 'FORK', ?, NULL, 0, ?, ?)",
                        (event_id, new_bid,
                         f"从分支「{parent['name']}」#{seq} 重试续跑：复用中断前已完整"
                         f"写出的 {reuse} 条快照（不计本次重跑），续跑其余语句", now))
                    meta.execute(
                        "INSERT INTO fork_runs (id, attempt_id, run_index, mode, "
                        "rerun, reused, status, event_id, started_at) "
                        "VALUES (?, ?, ?, 'resume', 0, ?, 'running', ?, ?)",
                        (run_id, attempt_id, run_index, reuse, event_id, now))
                    mode = "resume"
                    run_rerun = 0
                    new_working = self._branch_db(new_bid)
                    # 工作库可能含“语句已提交、但快照未写完”的尾部变更，
                    # 从最后一个完整锚点（step_reuse；reuse=0 用种子库）重建。
                    anchor = (self._snapshot_path(new_bid, reuse)
                              if reuse > 0 else self.seed_path)
                    copy_db(anchor, new_working)
                    snap0 = self._snapshot_path(new_bid, 0)
                    size0 = (snap0.stat().st_size if snap0.exists()
                             else copy_db(self.seed_path, snap0))

                # ---- 逐条重放：每条语句 -> 完整快照 -> 耐久记账 ----
                replay_conn = connect(new_working)  # 已校验过的历史语句，不再挂授权器
                try:
                    for i in range(reuse + 1, total + 1):
                        ps = to_replay[i - 1]
                        # 语句先在工作库提交（与真实顺序一致）
                        execute_statement(replay_conn, ps["sql"])
                        snap = self._snapshot_path(new_bid, i)
                        # 故障点：快照复制途中硬重启。真实子进程实测时先留下
                        # 残缺快照文件；进程内测试钩子直接抛异常模拟中断。
                        if self._fault_matches("snap_partial", i):
                            self._write_partial_snapshot_file(snap)
                        self._fault("snap_partial", i)
                        size = copy_db(new_working, snap)
                        # 快照已完整写出，此刻才把该条计入本次实跑
                        self._account_replayed_step(
                            meta, attempt_id, run_id, event_id,
                            i, ps, snap, size)
                        run_rerun += 1
                finally:
                    replay_conn.close()
                    replay_conn = None

                # 确定性校验：新分支末端与父分支同序号快照的三表数据必须一致
                parent_tip = self.get_step(branch_id, seq)
                same = self._logically_equal(
                    new_working, Path(parent_tip["snapshot_path"]))

                # ---- 正式登记分支与全部步骤（幂等重建，兼容半登记残留行）----
                final_now = time.time()
                meta.execute("DELETE FROM steps WHERE branch_id=?", (new_bid,))
                meta.execute("DELETE FROM branches WHERE id=?", (new_bid,))
                meta.execute(
                    "INSERT INTO branches (id, name, parent_branch_id, "
                    "fork_from_seq, source_rerun_count, replay_verified, "
                    "created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (new_bid, clean_name, branch_id, seq, total,
                     1 if same else 0, now))
                meta.execute(
                    "INSERT INTO steps (id, branch_id, seq, action, sql, "
                    "snapshot_path, snapshot_bytes, origin, created_at) "
                    "VALUES (?, ?, 0, 'INIT', '', ?, ?, 'seed', ?)",
                    (_new_id("st"), new_bid, str(snap0), size0, now))
                for i, ps in enumerate(to_replay, start=1):
                    ledger = meta.execute(
                        "SELECT snapshot_path, snapshot_bytes FROM "
                        "fork_step_ledger WHERE attempt_id=? AND seq=?",
                        (attempt_id, i)).fetchone()
                    if ledger is None:
                        raise SQLError(f"分叉进度台账缺失第 {i} 条，无法登记分支。")
                    meta.execute(
                        "INSERT INTO steps (id, branch_id, seq, action, sql, "
                        "changes, query_json, snapshot_path, snapshot_bytes, "
                        "origin, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, "
                        "?, 'replay', ?)",
                        (_new_id("st"), new_bid, i, ps["action"], ps["sql"],
                         ps["changes"], ps["query_json"],
                         ledger["snapshot_path"], ledger["snapshot_bytes"], now))
                    # 故障点：正式步骤登记到第 i 条回放步骤后硬重启
                    self._fault("register_step", i)

                detail = (
                    f"从分支「{parent['name']}」#{seq} "
                    f"{'首次分叉' if mode == 'fresh' else '重试续跑'}："
                    f"本次实际重跑 {run_rerun} 条"
                    + (f"，复用已完整快照 {reuse} 条（不计本次重跑）" if reuse else "")
                    + f"；该分叉节点共重放 {total} 条，确定性校验="
                    + ("通过" if same else "失败"))
                meta.execute(
                    "UPDATE events SET statements_rerun=?, detail=? WHERE id=?",
                    (run_rerun, detail, event_id))
                meta.execute(
                    "UPDATE fork_runs SET rerun=?, reused=?, status='done', "
                    "finished_at=? WHERE id=?",
                    (run_rerun, reuse, final_now, run_id))
                meta.execute(
                    "UPDATE fork_attempts SET done=?, status='completed', "
                    "completed_at=?, updated_at=? WHERE id=?",
                    (total, final_now, final_now, attempt_id))
                return {
                    "branch_id": new_bid,
                    "name": clean_name,
                    "rerun": run_rerun,
                    "reused": reuse,
                    "resumed": mode == "resume",
                    "attempt_total": total,
                    "verified": same,
                }
            finally:
                if replay_conn is not None:
                    replay_conn.close()
                meta.close()

    @staticmethod
    def _account_replayed_step(meta: sqlite3.Connection, attempt_id: str,
                               run_id: str, event_id: str, seq: int,
                               ps: sqlite3.Row, snap: Path, size: int) -> None:
        """一条语句重放且快照完整后，把台账/本次 run/attempt/事件计数一次落账。"""
        now = time.time()
        meta.execute("BEGIN IMMEDIATE")
        try:
            # OR REPLACE：极端情况下复用前缀校验短于台账 done（如台账快照事后
            # 损坏），重放同序号步骤时覆盖旧台账行，使其归属本次实跑。
            meta.execute(
                "INSERT OR REPLACE INTO fork_step_ledger (attempt_id, seq, "
                "run_id, action, sql, snapshot_path, snapshot_bytes, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (attempt_id, seq, run_id, ps["action"], ps["sql"],
                 str(snap), size, now))
            meta.execute("UPDATE fork_runs SET rerun=rerun+1 WHERE id=?",
                         (run_id,))
            meta.execute(
                "UPDATE fork_attempts SET done=?, updated_at=? WHERE id=?",
                (seq, now, attempt_id))
            meta.execute(
                "UPDATE events SET statements_rerun = "
                "(SELECT rerun FROM fork_runs WHERE id=?) WHERE id=?",
                (run_id, event_id))
            meta.execute("COMMIT")
        except Exception:
            meta.execute("ROLLBACK")
            raise

    @staticmethod
    def _logically_equal(path_a: Path, path_b: Path) -> bool:
        ca = connect(path_a)
        cb = connect(path_b)
        try:
            da = dump_tables(ca)
            db = dump_tables(cb)
            for t in TABLES:
                if da[t].columns != db[t].columns:
                    return False
                if da[t].rows != db[t].rows:
                    return False
            return True
        finally:
            ca.close()
            cb.close()

    # ------------------------------------------------------------------
    # 讲义：冻结两个不同分支的 SELECT 步骤
    # ------------------------------------------------------------------
    def create_handout(self, title: str, items: list[dict]) -> dict:
        with self.lock:
            if len(items) != 2:
                raise SQLError("讲义必须且只能选择两个查询步骤。")
            if not title or not title.strip():
                raise SQLError("讲义标题不能为空。")
            frozen = []
            branch_ids = set()
            for pos, spec in enumerate(items, start=1):
                step = self.get_step(spec["branch_id"], int(spec["seq"]))
                if step["action"] != "SELECT":
                    raise SQLError(f"第 {pos} 项不是 SELECT 查询，无法制讲义。")
                branch = self.get_step_branch(spec["branch_id"])
                branch_ids.add(spec["branch_id"])
                frozen.append({
                    "position": pos,
                    "branch_id": spec["branch_id"],
                    "branch_name": branch["name"],
                    "step_seq": step["seq"],
                    "sql": step["sql"],
                    "query_json": step["query_json"],
                })
            if len(branch_ids) != 2:
                raise SQLError("两个查询步骤必须来自不同分支。")
            meta = self._meta_conn()
            try:
                now = time.time()
                hid = _new_id("hd")
                meta.execute(
                    "INSERT INTO handouts (id, title, created_at) VALUES "
                    "(?, ?, ?)", (hid, title.strip(), now))
                for f in frozen:
                    meta.execute(
                        "INSERT INTO handout_items (id, handout_id, position, "
                        "branch_id, branch_name, step_seq, sql, query_json) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        (_new_id("hi"), hid, f["position"], f["branch_id"],
                         f["branch_name"], f["step_seq"], f["sql"],
                         f["query_json"]))
                meta.execute(
                    "INSERT INTO events (id, kind, branch_id, step_id, "
                    "statements_rerun, detail, created_at) VALUES "
                    "(?, 'HANDOUT', NULL, NULL, 0, ?, ?)",
                    (_new_id("ev"), f"生成讲义《{title.strip()}》", now))
            finally:
                meta.close()
            return {"handout_id": hid}

    def get_step_branch(self, branch_id: str) -> sqlite3.Row:
        return self.get_branch(branch_id)

    def list_handouts(self) -> list[sqlite3.Row]:
        conn = self._meta_conn()
        try:
            return conn.execute(
                "SELECT * FROM handouts ORDER BY created_at DESC").fetchall()
        finally:
            conn.close()

    def get_handout(self, handout_id: str) -> dict:
        conn = self._meta_conn()
        try:
            h = conn.execute("SELECT * FROM handouts WHERE id=?",
                             (handout_id,)).fetchone()
            if not h:
                raise SQLError("讲义不存在。")
            items = conn.execute(
                "SELECT * FROM handout_items WHERE handout_id=? "
                "ORDER BY position", (handout_id,)).fetchall()
            out_items = []
            for it in items:
                d = dict(it)
                d["query"] = json.loads(d.pop("query_json"))
                out_items.append(d)
            return {"handout": dict(h), "handout_items": out_items}
        finally:
            conn.close()

    # ------------------------------------------------------------------
    # 统计：重跑语句数、历史副本字节数（登记口径）、分叉尝试、事件流
    # ------------------------------------------------------------------
    def stats(self) -> dict:
        with self.lock:
            conn = self._meta_conn()
            try:
                total_rerun = conn.execute(
                    "SELECT COALESCE(SUM(statements_rerun),0) AS n FROM events"
                ).fetchone()["n"]
                rerun_by_kind = conn.execute(
                    "SELECT kind, SUM(statements_rerun) AS n FROM events "
                    "GROUP BY kind").fetchall()
                events = conn.execute(
                    "SELECT * FROM events ORDER BY created_at DESC LIMIT 30"
                ).fetchall()
                n_branches = conn.execute(
                    "SELECT COUNT(*) AS n FROM branches").fetchone()["n"]
                n_steps = conn.execute(
                    "SELECT COUNT(*) AS n FROM steps WHERE action != 'INIT'"
                ).fetchone()["n"]
                n_handouts = conn.execute(
                    "SELECT COUNT(*) AS n FROM handouts").fetchone()["n"]
                # 历史副本字节只认元数据中已登记的步骤快照（含各分支 step_0）。
                registered = conn.execute(
                    "SELECT COALESCE(SUM(snapshot_bytes),0) AS bytes, "
                    "COUNT(*) AS files FROM steps").fetchone()
                registered_paths = {
                    str(r["snapshot_path"]) for r in
                    conn.execute("SELECT snapshot_path FROM steps").fetchall()
                }
                fork_runs = conn.execute(
                    "SELECT r.id, r.attempt_id, r.run_index, r.mode, r.rerun, "
                    "r.reused, r.status, r.started_at, r.finished_at, r.event_id, "
                    "a.branch_id, a.parent_branch_id, a.fork_from_seq, "
                    "a.name AS attempt_name, a.total AS attempt_total, "
                    "a.done AS attempt_done, a.status AS attempt_status, "
                    "p.name AS parent_name "
                    "FROM fork_runs r JOIN fork_attempts a ON a.id=r.attempt_id "
                    "LEFT JOIN branches p ON p.id=a.parent_branch_id "
                    "ORDER BY r.started_at DESC, r.run_index DESC LIMIT 50"
                ).fetchall()
                n_interrupted_runs = conn.execute(
                    "SELECT COUNT(*) AS n FROM fork_runs "
                    "WHERE status='interrupted'").fetchone()["n"]
            finally:
                conn.close()

            snapshot_bytes = int(registered["bytes"])
            snapshot_files = int(registered["files"])
            seed_bytes = (self.seed_path.stat().st_size
                          if self.seed_path.exists() else 0)

            # 磁盘上存在、但 steps 未登记的快照（中断残留/半登记）：
            # 只作提示，绝不计入“为历史保留”的字节数。
            registered_resolved: set[Path] = set()
            for p in registered_paths:
                try:
                    registered_resolved.add(Path(p).resolve())
                except OSError:
                    continue
            orphan_bytes = 0
            orphan_files = 0
            for p in self.snapshots_dir.rglob("*.sqlite3"):
                try:
                    if p.resolve() not in registered_resolved:
                        orphan_bytes += p.stat().st_size
                        orphan_files += 1
                except OSError:
                    continue

            working_bytes = 0
            for p in self.branches_dir.glob("*.sqlite3"):
                try:
                    working_bytes += p.stat().st_size
                except OSError:
                    continue
            return {
                "total_rerun": total_rerun,
                "rerun_by_kind": {r["kind"]: r["n"] for r in rerun_by_kind},
                "events": [dict(e) for e in events],
                "fork_runs": [dict(r) for r in fork_runs],
                "n_interrupted_runs": n_interrupted_runs,
                "n_branches": n_branches,
                "n_steps": n_steps,
                "n_handouts": n_handouts,
                "snapshot_bytes": snapshot_bytes,
                "snapshot_files": snapshot_files,
                "seed_bytes": seed_bytes,
                "retained_bytes": snapshot_bytes + seed_bytes,
                "orphan_snapshot_bytes": orphan_bytes,
                "orphan_snapshot_files": orphan_files,
                "working_bytes": working_bytes,
            }
