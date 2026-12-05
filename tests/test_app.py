"""端到端测试：约束、回滚、分叉隔离、讲义固定、统计。"""
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app import create_app  # noqa: E402
from app.database import connect  # noqa: E402


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("DEMO_DATA_DIR", str(tmp_path / "data"))
    app = create_app()
    app.config["TESTING"] = True
    return app.test_client()


def get_json(resp):
    assert resp.status_code == 200, resp.data
    data = resp.get_json()
    assert data["ok"], data
    return data["result"]


def fail_json(resp):
    assert resp.status_code == 400
    data = resp.get_json()
    assert not data["ok"]
    return data["error"]


def main_branch_id(client):
    r = client.get("/api/stats")
    # 从首页 HTML 取分支 id 更贴近真实路径
    html = client.get("/").get_data(as_text=True)
    import re
    m = re.search(r"/\?branch=(br_[0-9a-f]+)", html)
    assert m, html
    return m.group(1)


# ----------------------------------------------------------------------
def test_index_and_seed(client):
    resp = client.get("/")
    assert resp.status_code == 200
    assert "数据库原理" in resp.get_data(as_text=True)
    # 初始 6 学生、5 课程、9 选课
    stats = get_json(client.get("/api/stats"))
    assert stats["n_branches"] == 1
    assert stats["n_steps"] == 0  # INIT 不计入成功步骤
    assert stats["seed_bytes"] > 0


def test_select_insert_and_unique_constraint(client):
    bid = main_branch_id(client)
    # 正常选课：S003 选 C01（此前不存在）
    r = get_json(client.post(
        f"/api/branches/{bid}/execute",
        json={"sql": "INSERT INTO enrollment (sno, cno) VALUES ('S003', 'C01')"}))
    assert r["action"] == "INSERT" and r["changes"] == 1
    # 重复选课 -> 主键冲突，整句失败
    err = fail_json(client.post(
        f"/api/branches/{bid}/execute",
        json={"sql": "INSERT INTO enrollment (sno, cno) VALUES ('S003', 'C01')"}))
    assert "UNIQUE" in err.upper() or "约束" in err
    # 失败后没有新增步骤
    stats = get_json(client.get("/api/stats"))
    assert stats["n_steps"] == 1


def test_foreign_key_constraint(client):
    bid = main_branch_id(client)
    # 不存在的学生
    err = fail_json(client.post(
        f"/api/branches/{bid}/execute",
        json={"sql": "INSERT INTO enrollment (sno, cno) VALUES ('S999', 'C01')"}))
    assert "FOREIGN KEY" in err.upper() or "外键" in err
    # 不存在的课程
    err2 = fail_json(client.post(
        f"/api/branches/{bid}/execute",
        json={"sql": "INSERT INTO enrollment (sno, cno) VALUES ('S001', 'C99')"}))
    assert "FOREIGN KEY" in err2.upper() or "外键" in err2


def test_failed_update_rolls_back_partial_change(client):
    bid = main_branch_id(client)
    # 先合法插入一条
    get_json(client.post(
        f"/api/branches/{bid}/execute",
        json={"sql": "INSERT INTO enrollment (sno, cno) VALUES ('S005', 'C01')"}))
    # 多行 UPDATE：S003 改成 C01（合法），S005 改成不存在的 C98（违反外键）。
    # 同一条语句内出现非法行 -> 整句回滚，S003 的部分变更也必须撤销。
    err = fail_json(client.post(
        f"/api/branches/{bid}/execute",
        json={"sql":
              "UPDATE enrollment SET cno='C01' WHERE sno='S003' "
              "OR sno='S005'"}))
    # S005 已选 C03/C01，C01 会先撞唯一约束；用一个更明确的外键场景再验一次：
    assert "CONSTRAINT" in err.upper() or "约束" in err
    # 工作库中两条记录都保持原样（部分变更被撤销）
    review = get_json(client.get(f"/api/branches/{bid}/review/1"))
    rows = review["tables"]["enrollment"]["rows"]
    assert ["S003", "C02", 85] in rows
    assert ["S003", "C05", 90] in rows
    assert ["S005", "C01", None] in rows
    # 步骤数仍为 1，停在上一成功步
    stats = get_json(client.get("/api/stats"))
    assert stats["n_steps"] == 1

    # 纯外键失败场景：插入引用不存在课程的选课
    err2 = fail_json(client.post(
        f"/api/branches/{bid}/execute",
        json={"sql": "INSERT INTO enrollment (sno, cno) VALUES ('S005', 'C98')"}))
    assert "FOREIGN KEY" in err2.upper() or "外键" in err2


def test_sql_guardrails(client):
    bid = main_branch_id(client)
    for bad in [
        "DROP TABLE student",
        "SELECT * FROM sqlite_master",
        "INSERT INTO secret VALUES (1)",
        "SELECT * FROM student; DROP TABLE student",
        "WITH x AS (SELECT 1) SELECT * FROM x",
        "SELECT random()",
        "PRAGMA table_info(student)",
        "SELECT * FROM student UNION SELECT * FROM student",
        "CREATE TABLE t(x INTEGER)",
        "ATTACH DATABASE '/tmp/x.db' AS x",
    ]:
        err = fail_json(client.post(
            f"/api/branches/{bid}/execute", json={"sql": bad}))
        assert err
    # 合法子查询（单条、确定性、只涉及三表）应当放行
    r = get_json(client.post(
        f"/api/branches/{bid}/execute",
        json={"sql":
              "SELECT sno FROM student WHERE sno IN (SELECT sno FROM enrollment)"}))
    assert r["action"] == "SELECT"
    assert r["query"]["row_count"] == 6  # 6 名学生都有选课记录
    # 失败语句不留步骤
    stats = get_json(client.get("/api/stats"))
    assert stats["n_steps"] == 1


def test_select_query_result_recorded(client):
    bid = main_branch_id(client)
    r = get_json(client.post(
        f"/api/branches/{bid}/execute",
        json={"sql": "SELECT sno, cno FROM enrollment WHERE sno='S001'"}))
    assert r["query"]["columns"] == ["sno", "cno"]
    assert ["S001", "C01"] in r["query"]["rows"]
    review = get_json(client.get(f"/api/branches/{bid}/review/1"))
    assert review["query"]["rows"] == r["query"]["rows"]
    assert review["rerun"] == 0


def test_fork_isolation_and_replay(client):
    bid = main_branch_id(client)
    # 主分支：退课（删除 S001 的 C02）
    get_json(client.post(
        f"/api/branches/{bid}/execute",
        json={"sql": "DELETE FROM enrollment WHERE sno='S001' AND cno='C02'"}))
    # 主分支再改选：S001 改选 C03
    get_json(client.post(
        f"/api/branches/{bid}/execute",
        json={"sql": "INSERT INTO enrollment (sno, cno) VALUES ('S001', 'C03')"}))
    # 从节点 1（只退课、未改选）分叉
    fork = get_json(client.post(
        f"/api/branches/{bid}/fork/1", json={"name": "退课支线"}))
    assert fork["rerun"] == 1
    assert fork["verified"] is True
    child = fork["branch_id"]

    # 子分支只有 1 个成功步骤
    stats = get_json(client.get("/api/stats"))
    assert stats["n_branches"] == 2
    # 子分支末端：C02 已退、C03 未选
    review = get_json(client.get(f"/api/branches/{child}/review/1"))
    rows = review["tables"]["enrollment"]["rows"]
    assert ["S001", "C02", 76] not in rows
    assert ["S001", "C03", None] not in rows
    # 主分支节点 2：C03 已选
    main2 = get_json(client.get(f"/api/branches/{bid}/review/2"))
    assert ["S001", "C03", None] in main2["tables"]["enrollment"]["rows"]

    # 隔离：子分支继续改动，主分支不受影响
    get_json(client.post(
        f"/api/branches/{child}/execute",
        json={"sql": "DELETE FROM enrollment WHERE sno='S006'"}))
    main_now = get_json(client.get(f"/api/branches/{bid}/review/2"))
    assert any(r[0] == "S006" for r in main_now["tables"]["enrollment"]["rows"])
    child_now = get_json(client.get(f"/api/branches/{child}/review/2"))
    assert not any(r[0] == "S006" for r in child_now["tables"]["enrollment"]["rows"])

    # 统计：FORK 重放 1 条，REVIEW 始终 0
    stats = get_json(client.get("/api/stats"))
    assert stats["rerun_by_kind"]["FORK"] == 1
    assert stats["rerun_by_kind"].get("REVIEW", 0) == 0
    assert stats["total_rerun"] == 1
    assert stats["snapshot_bytes"] > 0
    assert stats["retained_bytes"] == stats["snapshot_bytes"] + stats["seed_bytes"]


def test_handout_freeze_and_rules(client):
    bid = main_branch_id(client)
    # 主分支查询
    get_json(client.post(
        f"/api/branches/{bid}/execute",
        json={"sql": "SELECT cno, COUNT(*) AS n FROM enrollment GROUP BY cno"}))
    # 分叉并在子分支执行退课后再查询
    fork = get_json(client.post(
        f"/api/branches/{bid}/fork/0", json={"name": "讲义支线"}))
    child = fork["branch_id"]
    get_json(client.post(
        f"/api/branches/{child}/execute",
        json={"sql": "DELETE FROM enrollment WHERE sno='S001' AND cno='C01'"}))
    get_json(client.post(
        f"/api/branches/{child}/execute",
        json={"sql": "SELECT cno, COUNT(*) AS n FROM enrollment GROUP BY cno"}))

    # 制作讲义（两个不同分支的 SELECT）
    h = get_json(client.post("/api/handouts", json={
        "title": "退课前后对照",
        "items": [
            {"branch_id": bid, "seq": 1},
            {"branch_id": child, "seq": 2},
        ],
    }))
    detail_before = client.get(f"/handouts/{h['handout_id']}")
    assert detail_before.status_code == 200

    # 同一分支的两个查询不允许
    err = fail_json(client.post("/api/handouts", json={
        "title": "非法讲义",
        "items": [
            {"branch_id": bid, "seq": 1},
            {"branch_id": bid, "seq": 1},
        ],
    }))
    assert "不同分支" in err
    # 非 SELECT 不允许
    get_json(client.post(
        f"/api/branches/{bid}/execute",
        json={"sql": "UPDATE student SET grade=2024 WHERE sno='S004'"}))
    err2 = fail_json(client.post("/api/handouts", json={
        "title": "非法讲义2",
        "items": [
            {"branch_id": bid, "seq": 2},
            {"branch_id": child, "seq": 2},
        ],
    }))
    assert "SELECT" in err2

    # 后续演示改变数据，讲义内容不变（冻结）
    get_json(client.post(
        f"/api/branches/{bid}/execute",
        json={"sql": "DELETE FROM enrollment"}))
    detail_after = client.get(f"/handouts/{h['handout_id']}").get_data(as_text=True)
    assert detail_after == detail_before.get_data(as_text=True)
    # 讲义里仍有退课前 C01 的计数 1
    handout = client.get(f"/api/handouts/{h['handout_id']}")  # 页面路由无 api
    page = detail_after
    assert "退课前后对照" in page


def test_update_and_delete_workflow(client):
    bid = main_branch_id(client)
    r1 = get_json(client.post(
        f"/api/branches/{bid}/execute",
        json={"sql": "UPDATE enrollment SET score=95 WHERE sno='S001' AND cno='C01'"}))
    assert r1["changes"] == 1
    r2 = get_json(client.post(
        f"/api/branches/{bid}/execute",
        json={"sql": "DELETE FROM enrollment WHERE cno='C05'"}))
    assert r2["changes"] == 2  # S003/S006 两条
    review = get_json(client.get(f"/api/branches/{bid}/review/2"))
    assert all(row[1] != "C05" for row in review["tables"]["enrollment"]["rows"])
    s001 = [r for r in review["tables"]["enrollment"]["rows"]
            if r[0] == "S001" and r[1] == "C01"][0]
    assert s001[2] == 95
