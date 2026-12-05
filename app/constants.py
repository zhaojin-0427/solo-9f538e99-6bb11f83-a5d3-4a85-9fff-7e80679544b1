"""全局常量、样例库表结构与初始数据。"""
from __future__ import annotations

import os
from pathlib import Path

# 允许用户 SQL 访问的三张表
TABLES = ("student", "course", "enrollment")

# SELECT 最多返回的行数（演示足够，避免超大结果）
MAX_SELECT_ROWS = 500

# 允许的语句类型
ALLOWED_ACTIONS = ("SELECT", "INSERT", "UPDATE", "DELETE")

# 禁止出现的 DDL / 复合语句 / 非确定性函数等（小写词边界匹配）。
# 注意：INSERT/UPDATE/DELETE 是允许的句首动作，不在此表中。
FORBIDDEN_KEYWORDS = [
    "drop", "alter", "create", "replace", "trigger", "view", "index",
    "attach", "detach", "pragma", "vacuum", "reindex", "savepoint",
    "release", "with", "union", "intersect", "except", "join",
    "random", "randomblob", "now", "current_time", "current_date",
    "current_timestamp", "last_insert_rowid", "changes", "total_changes",
    "load_extension",
]

# 建表 DDL（样例库）
SCHEMA_SQL = """
CREATE TABLE student (
    sno   TEXT PRIMARY KEY,
    sname TEXT NOT NULL,
    sdept TEXT NOT NULL,
    grade INTEGER NOT NULL
);
CREATE TABLE course (
    cno   TEXT PRIMARY KEY,
    cname TEXT NOT NULL,
    credit REAL NOT NULL,
    cap   INTEGER NOT NULL
);
CREATE TABLE enrollment (
    sno TEXT NOT NULL,
    cno TEXT NOT NULL,
    score INTEGER,
    PRIMARY KEY (sno, cno),
    FOREIGN KEY (sno) REFERENCES student(sno),
    FOREIGN KEY (cno) REFERENCES course(cno)
);
"""

# 初始样例数据
SEED_SQL = """
INSERT INTO student (sno, sname, sdept, grade) VALUES
 ('S001', '张明', '计算机学院', 2023),
 ('S002', '李娜', '计算机学院', 2023),
 ('S003', '王芳', '数学学院',   2022),
 ('S004', '赵强', '数学学院',   2024),
 ('S005', '陈静', '外语学院',   2023),
 ('S006', '刘洋', '外语学院',   2022);
INSERT INTO course (cno, cname, credit, cap) VALUES
 ('C01', '数据库原理', 4.0, 60),
 ('C02', '高等数学',   5.0, 80),
 ('C03', '大学英语',   3.0, 70),
 ('C04', '数据结构',   4.0, 50),
 ('C05', '线性代数',   3.0, 60);
INSERT INTO enrollment (sno, cno, score) VALUES
 ('S001', 'C01', 88),
 ('S001', 'C02', 76),
 ('S002', 'C01', NULL),
 ('S002', 'C03', 92),
 ('S003', 'C02', 85),
 ('S003', 'C05', 90),
 ('S004', 'C02', NULL),
 ('S005', 'C03', 81),
 ('S006', 'C05', 79);
"""


def data_dir() -> Path:
    """运行时数据目录（容器内挂载卷）。"""
    p = Path(os.environ.get("DEMO_DATA_DIR", "/data"))
    p.mkdir(parents=True, exist_ok=True)
    return p


META_DB = "meta.sqlite3"
SEED_DB = "seed.sqlite3"
BRANCHES_DIR = "branches"
SNAPSHOTS_DIR = "snapshots"
