"""SQLite 连接、安全校验与单语句事务执行。"""
from __future__ import annotations

import re
import shutil
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .constants import (
    ALLOWED_ACTIONS,
    FORBIDDEN_KEYWORDS,
    MAX_SELECT_ROWS,
    SCHEMA_SQL,
    SEED_SQL,
    TABLES,
)


class SQLError(Exception):
    """用户 SQL 校验或执行失败（可安全展示给用户）。"""


# ---------------------------------------------------------------------------
# 连接
# ---------------------------------------------------------------------------
def connect(path: str | Path, *, authorizer: bool = False) -> sqlite3.Connection:
    conn = sqlite3.connect(str(path), timeout=30, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA synchronous = NORMAL;")
    if authorizer:
        conn.set_authorizer(_authorizer)
    return conn


# ---------------------------------------------------------------------------
# 授权器：只允许访问三张样例表
# ---------------------------------------------------------------------------
_ALLOWED_ACTIONS = {
    sqlite3.SQLITE_SELECT,
    sqlite3.SQLITE_READ,
    sqlite3.SQLITE_INSERT,
    sqlite3.SQLITE_UPDATE,
    sqlite3.SQLITE_DELETE,
    sqlite3.SQLITE_TRANSACTION,
}


def _authorizer(action: int, arg1: str | None, arg2: str | None,
                db_name: str | None, trigger: str | None) -> int:
    if action in _ALLOWED_ACTIONS:
        # READ/INSERT/UPDATE/DELETE 会给出表名
        if action in (sqlite3.SQLITE_READ, sqlite3.SQLITE_INSERT,
                      sqlite3.SQLITE_UPDATE, sqlite3.SQLITE_DELETE):
            if arg1 not in TABLES:
                # 抛受控异常而不是返回 DENY：DENY 会产生难懂的
                # sqlite3.DatabaseError，这里统一转成可展示的 SQLError
                raise SQLError(f"只允许访问样例三表，拒绝访问: {arg1}")
        return sqlite3.SQLITE_OK
    # 函数调用：只放行确定性的普通函数（随机类已在关键字层拦截）
    if action == sqlite3.SQLITE_FUNCTION:
        return sqlite3.SQLITE_OK
    raise SQLError("该 SQL 操作不在允许范围内（仅 SELECT/INSERT/UPDATE/DELETE 三表操作）。")


# ---------------------------------------------------------------------------
# 语句校验
# ---------------------------------------------------------------------------
_WORD_RE = re.compile(r"[a-z_]+")


def validate_sql(sql: str) -> str:
    """返回规范化后的语句，或抛 SQLError。"""
    if not sql or not sql.strip():
        raise SQLError("语句为空。")
    stripped = sql.strip().rstrip(";").strip()
    if not stripped:
        raise SQLError("语句为空。")
    # 只允许单条语句：sqlite3 的 complete 不挡多条，直接按分号粗判
    # （演示场景不支持字符串字面量内的分号写法，简单可靠）
    if ";" in stripped:
        raise SQLError("只允许执行单条语句，检测到多个语句。")
    lowered = stripped.lower()
    head = _WORD_RE.match(lowered)
    if not head or head.group() not in ("select", "insert", "update", "delete"):
        raise SQLError(
            "只接受单条 SELECT / INSERT / UPDATE / DELETE，"
            f"当前语句开头为: {head.group() if head else '?'}")
    for kw in FORBIDDEN_KEYWORDS:
        if re.search(rf"(?<![a-z0-9_]){re.escape(kw)}(?![a-z0-9_])", lowered):
            raise SQLError(f"语句包含不允许的关键字/函数: {kw.upper()}")
    return stripped


@dataclass
class QueryResult:
    columns: list[str]
    rows: list[list[Any]]
    row_count: int
    truncated: bool = False

    def to_jsonable(self) -> dict:
        return {
            "columns": self.columns,
            "rows": self.rows,
            "row_count": self.row_count,
            "truncated": self.truncated,
        }


@dataclass
class ExecOutcome:
    action: str
    changes: int = 0
    query: QueryResult | None = None


def execute_statement(conn: sqlite3.Connection, sql: str) -> ExecOutcome:
    """在显式事务中执行一条已校验语句。

    调用方负责 try/except：任何异常都意味着事务回滚，库文件不留部分变更。
    """
    safe_sql = validate_sql(sql)
    action = safe_sql.split(None, 1)[0].upper()
    conn.execute("BEGIN IMMEDIATE;")
    try:
        cur = conn.execute(safe_sql)
        if action == "SELECT":
            fetched = cur.fetchmany(MAX_SELECT_ROWS + 1)
            truncated = len(fetched) > MAX_SELECT_ROWS
            fetched = fetched[:MAX_SELECT_ROWS]
            columns = [d[0] for d in cur.description] if cur.description else []
            result = QueryResult(
                columns=columns,
                rows=[list(r) for r in fetched],
                row_count=len(fetched),
                truncated=truncated,
            )
            conn.execute("COMMIT;")
            return ExecOutcome(action=action, query=result)
        changed = cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else 0
        conn.execute("COMMIT;")
        return ExecOutcome(action=action, changes=changed)
    except SQLError:
        # 校验类 / 授权器抛出的受控异常：回滚后原样上抛
        conn.execute("ROLLBACK;")
        raise
    except sqlite3.Error as exc:
        # 约束冲突等底层错误：整句回滚，转成可展示的受控错误
        conn.execute("ROLLBACK;")
        raise SQLError(f"SQL 执行失败（已回滚，不留部分变更）：{exc}") from exc
    except Exception:
        conn.execute("ROLLBACK;")
        raise


# ---------------------------------------------------------------------------
# 快照与初始化
# ---------------------------------------------------------------------------
def copy_db(src: str | Path, dst: str | Path) -> int:
    """一致性复制一个 sqlite 库（含 wal 落盘），返回目标文件字节数。

    目标若已存在（例如中断时分叉留下的“写了一半”的残缺快照），先删除目标
    及其 WAL/SHM 侧车再复制：backup API 写入一个损坏的既有目标库会报
    “file is not a database”，而快照语义本身就是用本次完整副本覆盖旧文件。
    """
    src = Path(src)
    dst = Path(dst)
    dst.parent.mkdir(parents=True, exist_ok=True)
    for suffix in ("", "-wal", "-shm"):
        stale = Path(str(dst) + suffix)
        try:
            if stale.exists():
                stale.unlink()
        except OSError:
            pass
    # 用 sqlite backup API，保证 WAL 内容合并进单一文件
    src_conn = sqlite3.connect(str(src))
    try:
        dst_conn = sqlite3.connect(str(dst))
        try:
            src_conn.backup(dst_conn)
        finally:
            dst_conn.close()
    finally:
        src_conn.close()
    return dst.stat().st_size


def init_sample_db(path: str | Path) -> None:
    """创建样例库（表 + 初始数据），开启外键。"""
    path = Path(path)
    if path.exists():
        path.unlink()
    conn = connect(path)
    try:
        conn.executescript(SCHEMA_SQL)
        conn.executescript(SEED_SQL)
    finally:
        conn.close()


def dump_tables(conn: sqlite3.Connection) -> dict[str, QueryResult]:
    """读取三张表的当前全部数据（回看节点用）。"""
    out: dict[str, QueryResult] = {}
    for table in TABLES:
        cur = conn.execute(f"SELECT * FROM {table}")
        columns = [d[0] for d in cur.description]
        rows = [list(r) for r in cur.fetchall()]
        out[table] = QueryResult(columns=columns, rows=rows, row_count=len(rows))
    return out
