"""分叉中断恢复与统计口径测试。

覆盖任务要求的两项修正：
1. 分叉途中中断：已实际重跑且完整快照写出的语句条数耐久可见；重启后可查；
   从同一节点重试单独计数，复用的完整快照不计本次，两次实跑都进累计。
2. 历史副本字节只统计种子库 + steps 已登记快照；未登记残留文件只计 orphan。

中断用 Store.crash_hook 在指定一致性点抛异常模拟（等价于进程被硬杀后
新 Store 重新打开同一数据卷）；真实 SIGKILL + HTTP 的端到端实测见
scripts/verify_fork_recovery.py。
"""
from __future__ import annotations

import re

import pytest

from app import create_app
from app.store import Store


class _SimulatedCrash(RuntimeError):
    """测试用：模拟进程在一致性点被硬重启。"""


FOUR_STMTS = [
    "INSERT INTO student (sno, sname, sdept, grade) "
    "VALUES ('S007', '测试甲', '计算机学院', 2024)",
    "INSERT INTO course (cno, cname, credit, cap) "
    "VALUES ('C06', '测试课', 2.0, 30)",
    "INSERT INTO enrollment (sno, cno, score) "
    "VALUES ('S007', 'C06', 90)",
    "UPDATE enrollment SET score=95 WHERE sno='S007' AND cno='C06'",
]


@pytest.fixture()
def store(tmp_path, monkeypatch):
    monkeypatch.setenv("DEMO_DATA_DIR", str(tmp_path / "data"))
    return Store()


def main_id(s: Store) -> str:
    return s.list_branches()[0]["id"]


def build_parent(s: Store, n: int = 4) -> str:
    bid = main_id(s)
    for sql in FOUR_STMTS[:n]:
        s.execute_step(bid, sql)
    return bid


def crash_at(point: str, seq: int):
    def hook(p: str, i: int | None):
        if p == point and i == seq:
            raise _SimulatedCrash(f"simulated crash at {point}:{seq}")
    return hook


def test_snapshot_incomplete_interruption_count_survives_and_resumes(store):
    bid = build_parent(store, 4)
    store.crash_hook = crash_at("snap_partial", 3)

    # 第 3 条快照写到一半时“硬重启”：前 2 条已重跑且快照完整并记账
    with pytest.raises(_SimulatedCrash):
        store.fork(bid, 4, "快照中断支线")

    # 用原数据卷重新打开（模拟重启）
    restarted = Store()
    stats = restarted.stats()
    assert stats["total_rerun"] == 2
    assert stats["rerun_by_kind"]["FORK"] == 2
    assert stats["n_interrupted_runs"] == 1

    runs = stats["fork_runs"]
    assert len(runs) == 1
    assert runs[0]["mode"] == "fresh"
    assert runs[0]["status"] == "interrupted"
    assert runs[0]["rerun"] == 2
    assert runs[0]["reused"] == 0

    # 未建成的分支没有正式 steps 登记：其快照文件全部是 orphan，不计历史字节
    assert stats["orphan_snapshot_files"] >= 3
    assert stats["orphan_snapshot_bytes"] > 0
    assert [b["id"] for b in restarted.list_branches() if b["id"] != bid] == []
    retained_after_crash = stats["retained_bytes"]
    assert retained_after_crash == stats["snapshot_bytes"] + stats["seed_bytes"]

    # 从同一节点重试：续跑同一尝试，复用 2 条完整快照，只新跑 2 条
    result = restarted.fork(bid, 4, "快照中断重试")
    assert result["resumed"] is True
    assert result["reused"] == 2
    assert result["rerun"] == 2
    assert result["attempt_total"] == 4
    assert result["verified"] is True
    child = result["branch_id"]

    stats2 = restarted.stats()
    # 两次实跑条数都计入累计：中断那次 2 + 续跑这次 2 = 4
    assert stats2["total_rerun"] == 4
    assert stats2["rerun_by_kind"]["FORK"] == 4
    by_run = {(r["run_index"], r["mode"]): (r["status"], r["rerun"], r["reused"])
              for r in stats2["fork_runs"]}
    assert by_run[(1, "fresh")] == ("interrupted", 2, 0)
    assert by_run[(2, "resume")] == ("done", 2, 2)

    # 完成后全部快照登记，孤儿清零，历史字节增加
    assert stats2["orphan_snapshot_files"] == 0
    assert stats2["snapshot_bytes"] > stats["snapshot_bytes"]
    assert stats2["retained_bytes"] > retained_after_crash

    # 分支步骤齐全（0..4），末端数据与父节点一致（score=95）
    seqs = [s["seq"] for s in restarted.list_steps(child)]
    assert seqs == [0, 1, 2, 3, 4]
    review = restarted.review(child, 4)
    assert ["S007", "C06", 95] in review["tables"]["enrollment"]["rows"]


def test_registration_incomplete_interruption_then_resume_reuses_all(store):
    bid = build_parent(store, 4)
    # 全部 4 条重放与快照已完成、逐句计数已耐久；在正式步骤登记到第 2 条后中断
    store.crash_hook = crash_at("register_step", 2)
    with pytest.raises(_SimulatedCrash):
        store.fork(bid, 4, "登记中断支线")

    restarted = Store()
    stats = restarted.stats()
    # 记账在重放阶段逐句落盘，登记阶段中断也不丢已完成的 4 条
    assert stats["total_rerun"] == 4
    run = stats["fork_runs"][0]
    assert run["status"] == "interrupted" and run["rerun"] == 4

    # 半登记：子分支已有 branch 行 + INIT + 2 条回放步骤；第 3/4 条快照未登记
    partial_branches = [b for b in restarted.list_branches() if b["id"] != bid]
    assert len(partial_branches) == 1
    child = partial_branches[0]["id"]
    assert [s["seq"] for s in restarted.list_steps(child)] == [0, 1, 2]
    assert stats["orphan_snapshot_files"] >= 2

    # 重试续跑：台账 4 条快照全部完好 -> 全部复用，本次实跑 0 条
    result = restarted.fork(bid, 4, "登记中断重试")
    assert result["resumed"] is True
    assert result["reused"] == 4
    assert result["rerun"] == 0
    assert result["verified"] is True

    stats2 = restarted.stats()
    # 第一次实跑 4 条已计入；第二次实跑 0 条（全复用），累计仍为 4
    assert stats2["total_rerun"] == 4
    assert stats2["rerun_by_kind"]["FORK"] == 4
    assert stats2["orphan_snapshot_files"] == 0
    assert [s["seq"] for s in restarted.list_steps(child)] == [0, 1, 2, 3, 4]
    review = restarted.review(child, 4)
    assert ["S007", "C06", 95] in review["tables"]["enrollment"]["rows"]


def test_orphan_snapshot_files_never_counted(store):
    bid = build_parent(store, 2)
    result = store.fork(bid, 2, "正常支线")
    child = result["branch_id"]
    stats = store.stats()
    registered_bytes = stats["snapshot_bytes"]

    # 人为塞入一个未登记的残缺快照（模拟其他中断尝试的残留）
    orphan_dir = store.snapshots_dir / "br_orphan123"
    orphan_dir.mkdir(parents=True, exist_ok=True)
    fake = orphan_dir / "step_9.sqlite3"
    fake.write_bytes(b"not a real sqlite db" * 64)

    stats2 = store.stats()
    assert stats2["snapshot_bytes"] == registered_bytes  # 登记口径不变
    assert stats2["orphan_snapshot_files"] == 1
    assert stats2["orphan_snapshot_bytes"] == fake.stat().st_size
    assert stats2["retained_bytes"] == stats2["snapshot_bytes"] + stats2["seed_bytes"]
    # 正常支线仍可回看
    assert store.review(child, 2)["rerun"] == 0


def test_repeated_fork_same_node_counted_separately(store):
    bid = build_parent(store, 3)
    r1 = store.fork(bid, 3, "第一次分叉")
    assert r1["rerun"] == 3 and r1["resumed"] is False
    r2 = store.fork(bid, 3, "同节点第二次分叉")
    assert r2["rerun"] == 3 and r2["resumed"] is False
    assert r1["branch_id"] != r2["branch_id"]

    stats = store.stats()
    assert stats["rerun_by_kind"]["FORK"] == 6
    assert stats["total_rerun"] == 6
    assert stats["n_branches"] == 3
    assert stats["orphan_snapshot_files"] == 0
    modes = [(r["mode"], r["status"], r["rerun"]) for r in stats["fork_runs"]]
    assert ("fresh", "done", 3) in modes


def test_corrupt_ledger_prefix_is_rerun_not_reused(store):
    """台账前缀中某快照事后损坏：只复用完好的连续前缀，损坏段重跑并覆盖台账。"""
    bid = build_parent(store, 3)
    store.crash_hook = crash_at("register_step", 2)
    with pytest.raises(_SimulatedCrash):
        store.fork(bid, 3, "登记中断支线")

    restarted = Store()
    child = restarted.stats()["fork_runs"][0]["branch_id"]
    # 外部破坏 step_2 快照（台账仍在、done=3）
    bad = restarted.snapshots_dir / child / "step_2.sqlite3"
    bad.write_bytes(b"corrupt-snapshot-content" * 500)

    result = restarted.fork(bid, 3, "损坏前缀重试")
    assert result["resumed"] is True
    assert result["reused"] == 1   # 只有 step_1 完好可复用
    assert result["rerun"] == 2    # step_2、step_3 重新实跑
    assert result["verified"] is True

    stats = restarted.stats()
    # 第一次实跑 3 条 + 续跑实跑 2 条，都进累计
    assert stats["total_rerun"] == 5
    assert [s["seq"] for s in restarted.list_steps(child)] == [0, 1, 2, 3]
    review = restarted.review(child, 3)
    assert ["S007", "C06", 90] in review["tables"]["enrollment"]["rows"]


def test_stats_page_renders_fork_run_section(tmp_path, monkeypatch):
    monkeypatch.setenv("DEMO_DATA_DIR", str(tmp_path / "data"))
    app = create_app()
    client = app.test_client()
    html = client.get("/").get_data(as_text=True)
    bid = re.search(r"/\?branch=(br_[0-9a-f]+)", html).group(1)
    client.post(f"/api/branches/{bid}/execute",
                json={"sql": FOUR_STMTS[0]})
    resp = client.post(f"/api/branches/{bid}/fork/1", json={"name": "页面验证支线"})
    assert resp.status_code == 200 and resp.get_json()["ok"]
    page = client.get("/stats")
    assert page.status_code == 200
    text = page.get_data(as_text=True)
    assert "分叉尝试与重试记录" in text
    assert "首次重放" in text
    assert "未登记的中断残留快照" in text
    api = client.get("/api/stats").get_json()["result"]
    assert api["fork_runs"][0]["rerun"] == 1
