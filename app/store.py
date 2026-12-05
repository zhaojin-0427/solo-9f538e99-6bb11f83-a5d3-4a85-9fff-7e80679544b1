"""元数据存储：分支、步骤、事件、讲义；分叉重放与统计。"""
from __future__ import annotations

import json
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
"""


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


class Store:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.root = data_dir()
        self.meta_path = self.root / META_DB
        self.seed_path = self.root / SEED_DB
        self.branches_dir = self.root / BRANCHES_DIR
        self.snapshots_dir = self.root / SNAPSHOTS_DIR
        self.branches_dir.mkdir(parents=True, exist_ok=True)
        self.snapshots_dir.mkdir(parents=True, exist_ok=True)
        self._init_meta()
        self._init_seed_and_main_branch()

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
    # 从某节点分叉：在新分支上从种子库重放 1..seq，逐句留快照
    # ------------------------------------------------------------------
    def fork(self, branch_id: str, seq: int, name: str) -> dict:
        with self.lock:
            parent = self.get_branch(branch_id)
            if seq < 0:
                raise SQLError("节点序号非法。")
            parent_steps = self.list_steps(branch_id)
            live_steps = [s for s in parent_steps if s["action"] != "INIT"]
            if seq > len(live_steps):
                raise SQLError("分叉节点超出分支长度。")
            if not name or not name.strip():
                raise SQLError("分支名称不能为空。")

            new_id = _new_id("br")
            new_working = self._branch_db(new_id)
            # 从种子库开始
            copy_db(self.seed_path, new_working)
            # 初始快照
            snap0 = self._snapshot_path(new_id, 0)
            size0 = copy_db(self.seed_path, snap0)

            to_replay = live_steps[:seq]
            conn = connect(new_working)  # 重放已校验过的历史语句，不再挂授权器
            try:
                for i, ps in enumerate(to_replay, start=1):
                    execute_statement(conn, ps["sql"])
                    snap = self._snapshot_path(new_id, i)
                    copy_db(new_working, snap)
            finally:
                conn.close()

            # 确定性校验：新分支末端与父分支同序号快照的表数据必须完全一致
            parent_tip = self.get_step(branch_id, seq)
            same = self._logically_equal(new_working,
                                         Path(parent_tip["snapshot_path"]))

            meta = self._meta_conn()
            try:
                now = time.time()
                meta.execute(
                    "INSERT INTO branches (id, name, parent_branch_id, "
                    "fork_from_seq, source_rerun_count, replay_verified, "
                    "created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (new_id, name.strip(), branch_id, seq, seq,
                     1 if same else 0, now))
                meta.execute(
                    "INSERT INTO steps (id, branch_id, seq, action, sql, "
                    "snapshot_path, snapshot_bytes, origin, created_at) "
                    "VALUES (?, ?, 0, 'INIT', '', ?, ?, 'seed', ?)",
                    (_new_id("st"), new_id, str(snap0), size0, now))
                for i, ps in enumerate(to_replay, start=1):
                    snap = self._snapshot_path(new_id, i)
                    meta.execute(
                        "INSERT INTO steps (id, branch_id, seq, action, sql, "
                        "changes, query_json, snapshot_path, snapshot_bytes, "
                        "origin, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, "
                        "?, 'replay', ?)",
                        (_new_id("st"), new_id, i, ps["action"], ps["sql"],
                         ps["changes"], ps["query_json"], str(snap),
                         snap.stat().st_size, now))
                meta.execute(
                    "INSERT INTO events (id, kind, branch_id, step_id, "
                    "statements_rerun, detail, created_at) VALUES "
                    "(?, 'FORK', ?, NULL, ?, ?, ?)",
                    (_new_id("ev"), new_id, seq,
                     f"从分支「{parent['name']}」#{seq} 分叉，重放 {seq} 条"
                     f"，确定性校验={'通过' if same else '失败'}", now))
            finally:
                meta.close()
            return {
                "branch_id": new_id,
                "name": name.strip(),
                "rerun": seq,
                "verified": same,
            }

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
    # 统计：重跑语句数、历史副本字节数、事件流
    # ------------------------------------------------------------------
    def stats(self) -> dict:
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
        finally:
            conn.close()

        snapshot_bytes = 0
        snapshot_files = 0
        for p in self.snapshots_dir.rglob("*.sqlite3"):
            snapshot_bytes += p.stat().st_size
            snapshot_files += 1
        seed_bytes = self.seed_path.stat().st_size if self.seed_path.exists() else 0
        working_bytes = 0
        for p in self.branches_dir.glob("*.sqlite3"):
            working_bytes += p.stat().st_size
        return {
            "total_rerun": total_rerun,
            "rerun_by_kind": {r["kind"]: r["n"] for r in rerun_by_kind},
            "events": [dict(e) for e in events],
            "n_branches": n_branches,
            "n_steps": n_steps,
            "n_handouts": n_handouts,
            "snapshot_bytes": snapshot_bytes,
            "snapshot_files": snapshot_files,
            "seed_bytes": seed_bytes,
            "retained_bytes": snapshot_bytes + seed_bytes,
            "working_bytes": working_bytes,
        }
