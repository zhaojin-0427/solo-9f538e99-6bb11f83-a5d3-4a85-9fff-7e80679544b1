#!/usr/bin/env python3
"""端到端实测脚本：正常分叉 + 两类中断（快照未写完 / 步骤未登记齐）+ 同卷重启 + 同节点重试。

流程（每个场景使用独立 DEMO_DATA_DIR，即独立“数据卷”）：
  0. 正常分叉 4 条：断言本次实跑 4、累计 4、孤儿 0、末端数据正确；同卷重启后仍在。
  A. DEMO_CRASH_AT=snap_partial:3 启动服务并分叉 4 条 -> 进程被 SIGKILL
     （第 3 条快照复制途中，磁盘留下残缺快照）；
     用同一数据卷、不带故障变量重启 -> /api/stats 仍能查到中断那次实跑 2 条；
     未登记残留快照不计入历史字节；从同一节点重试 -> 续跑复用 2 条、新跑 2 条，
     两次实跑累计 4；再次重启结果保留。
  B. DEMO_CRASH_AT=register_step:2 启动并分叉 4 条 -> 在正式步骤登记到第 2 条后
     SIGKILL（步骤未登记齐）；同卷重启 -> 记账在重放阶段逐句落盘，中断那次 4 条
     仍可查；第 3/4 条快照属未登记孤儿；重试 -> 4 条完整快照全部复用、本次 0 条，
     分支登记齐全，累计仍为 4。

仅依赖标准库 + 项目依赖（Flask）。退出码 0 表示全部断言通过。
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ARTIFACT_ROOT = Path(os.environ.get("VERIFY_DIR", "/tmp/fork-recovery-verify"))

PARENT_STMTS = [
    "INSERT INTO student (sno, sname, sdept, grade) "
    "VALUES ('S007', '测试甲', '计算机学院', 2024)",
    "INSERT INTO course (cno, cname, credit, cap) "
    "VALUES ('C06', '测试课', 2.0, 30)",
    "INSERT INTO enrollment (sno, cno, score) "
    "VALUES ('S007', 'C06', 90)",
    "UPDATE enrollment SET score=95 WHERE sno='S007' AND cno='C06'",
]

CHECKS: list[tuple[str, bool, str]] = []


def check(cond: bool, name: str, detail: str = "") -> None:
    CHECKS.append((name, bool(cond), detail))
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))


def http(method: str, url: str, body: dict | None = None, timeout: int = 30):
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw}


class Server:
    def __init__(self, data_dir: Path, port: int, crash: str | None, log_path: Path):
        self.data_dir = data_dir
        self.port = port
        self.log_f = open(log_path, "wb")
        env = os.environ.copy()
        env["DEMO_DATA_DIR"] = str(data_dir)
        env["PORT"] = str(port)
        if crash:
            env["DEMO_CRASH_AT"] = crash
        else:
            env.pop("DEMO_CRASH_AT", None)
        self.proc = subprocess.Popen(
            [sys.executable, str(ROOT / "run.py")],
            cwd=str(ROOT), env=env, stdout=self.log_f,
            stderr=subprocess.STDOUT)

    def base(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def wait_ready(self, timeout: float = 45) -> dict:
        deadline = time.time() + timeout
        last = ""
        while time.time() < deadline:
            if self.proc.poll() is not None:
                self.log_f.flush()
                raise RuntimeError(
                    f"服务提前退出 code={self.proc.returncode}，见日志 {self.log_f.name}")
            try:
                status, data = http("GET", f"{self.base()}/api/stats", timeout=3)
                if status == 200 and data.get("ok"):
                    return data["result"]
            except Exception as exc:  # 启动中连接被拒
                last = repr(exc)
            time.sleep(0.3)
        raise RuntimeError(f"服务 {self.port} 未就绪: {last}")

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)
        try:
            self.log_f.close()
        except Exception:
            pass

    def wait_killed(self, timeout: float = 20) -> int:
        rc = self.proc.wait(timeout=timeout)
        self.log_f.flush()
        return rc


def main_branch_id(port: int) -> str:
    # 首页返回 HTML，直接用 urllib 取文本
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=10) as resp:
        text = resp.read().decode("utf-8")
    m = re.search(r"/\?branch=(br_[0-9a-f]+)", text)
    assert m, "首页未找到主分支 id"
    return m.group(1)


def setup_parent(port: int, bid: str, n: int = 4) -> None:
    for sql in PARENT_STMTS[:n]:
        status, data = http("POST", f"http://127.0.0.1:{port}/api/branches/{bid}/execute",
                           {"sql": sql})
        assert status == 200 and data.get("ok"), (status, data)


def fork(port: int, bid: str, seq: int, name: str, **extra):
    return http("POST", f"http://127.0.0.1:{port}/api/branches/{bid}/fork/{seq}",
                {"name": name, **extra}, timeout=60)


def stats(port: int) -> dict:
    _, data = http("GET", f"http://127.0.0.1:{port}/api/stats")
    assert data["ok"], data
    return data["result"]


def review_score(port: int, child: str, seq: int = 4):
    _, data = http("GET", f"http://127.0.0.1:{port}/api/branches/{child}/review/{seq}")
    assert data["ok"], data
    rows = data["result"]["tables"]["enrollment"]["rows"]
    return ["S007", "C06", 95] in rows, rows


def count_fork_buttons(port: int, branch_id: str) -> int:
    with urllib.request.urlopen(
            f"http://127.0.0.1:{port}/?branch={branch_id}", timeout=10) as resp:
        text = resp.read().decode("utf-8")
    return len(re.findall(rf"openFork\('{re.escape(branch_id)}', \d+\)", text))


def snapshot_tree(data_dir: Path) -> str:
    lines = []
    for p in sorted((data_dir / "snapshots").rglob("*")) if (data_dir / "snapshots").exists() else []:
        if p.is_file():
            lines.append(f"    {p.relative_to(data_dir)}  {p.stat().st_size} B")
    return "\n".join(lines) or "    (无 snapshots 目录)"


def scenario_normal(base: Path) -> None:
    print("\n=== 场景 0：正常分叉（逐条重放）+ 同卷重启 ===")
    d = base / "normal"
    logs = base / "logs"
    srv = Server(d, 18081, None, logs / "normal-1.log")
    try:
        srv.wait_ready()
        bid = main_branch_id(18081)
        setup_parent(18081, bid)
        status, data = fork(18081, bid, 4, "正常分叉-演示线")
        check(status == 200 and data.get("ok"), "正常分叉请求成功", str(data)[:300])
        res = data["result"]
        check(res["rerun"] == 4 and res["resumed"] is False and res["verified"] is True,
              "正常分叉本次实跑 4 条、非续跑、校验通过", json.dumps(res, ensure_ascii=False))
        st = stats(18081)
        check(st["total_rerun"] == 4 and st["rerun_by_kind"].get("FORK") == 4,
              "统计累计重跑=4（FORK=4）", f"total={st['total_rerun']}")
        check(st["orphan_snapshot_files"] == 0, "正常分叉无未登记孤儿快照",
              f"orphan={st['orphan_snapshot_files']}")
        ok, _ = review_score(18081, res["branch_id"])
        check(ok, "子分支 #4 末端 S007/C06 score=95（重放结果正确）")
        with urllib.request.urlopen(f"{srv.base()}/stats", timeout=10) as resp:
            page = resp.read().decode("utf-8")
        check("分叉尝试与重试记录" in page and "首次重放" in page,
              "/stats 页面渲染分叉记录区块")
    finally:
        srv.stop()

    # 同数据卷重启
    srv2 = Server(d, 18081, None, logs / "normal-2.log")
    try:
        st = srv2.wait_ready()
        check(st["total_rerun"] == 4, "原数据卷重启后累计重跑仍为 4",
              f"total={st['total_rerun']}")
        with urllib.request.urlopen(f"{srv2.base()}/", timeout=10) as resp:
            home = resp.read().decode("utf-8")
        check("正常分叉-演示线" in home, "重启后正常分叉分支仍在分支列表")
    finally:
        srv2.stop()


def scenario_snapshot_crash(base: Path) -> None:
    print("\n=== 场景 A：快照未写完时 SIGKILL -> 同卷重启查统计 -> 同节点重试 ===")
    d = base / "crash-snap"
    logs = base / "logs"
    srv = Server(d, 18082, "snap_partial:3", logs / "snap-crash-1.log")
    try:
        srv.wait_ready()
        bid = main_branch_id(18082)
        setup_parent(18082, bid)
        http_exc = ""
        try:
            status, data = fork(18082, bid, 4, "快照中断线", timeout=20)
            http_exc = f"意外收到响应 status={status} body={str(data)[:200]}"
        except Exception as exc:  # 进程被 SIGKILL，连接断开
            http_exc = f"{type(exc).__name__}: {exc}"
        rc = srv.wait_killed()
        check(rc == -9, "故障点触发后服务进程被 SIGKILL（返回码 -9）",
              f"rc={rc}; http={http_exc[:160]}")
        print("  中断后磁盘快照文件：")
        print(snapshot_tree(d))
    finally:
        srv.stop()

    srv2 = Server(d, 18082, None, logs / "snap-restart-1.log")
    try:
        st = srv2.wait_ready()
        runs = st["fork_runs"]
        check(len(runs) == 1 and runs[0]["status"] == "interrupted"
              and runs[0]["mode"] == "fresh" and runs[0]["rerun"] == 2,
              "重启后查到中断那次实跑：已完成 2 条、状态 interrupted",
              json.dumps(runs[:1], ensure_ascii=False))
        check(st["total_rerun"] == 2 and st["rerun_by_kind"].get("FORK") == 2,
              "中断那次的 2 条已计入累计（修复前为 0/丢失）",
              f"total={st['total_rerun']}")
        check(st["orphan_snapshot_files"] >= 3 and st["orphan_snapshot_bytes"] > 0,
              "未建成分支的残留快照列为 orphan，不计入历史副本",
              f"orphan_files={st['orphan_snapshot_files']} "
              f"orphan_bytes={st['orphan_snapshot_bytes']}")
        check(st["retained_bytes"] == st["snapshot_bytes"] + st["seed_bytes"],
              "历史保留合计 = 已登记快照 + 种子库")
        with urllib.request.urlopen(f"{srv2.base()}/", timeout=10) as resp:
            home = resp.read().decode("utf-8")
        check("快照中断线" not in home, "未建成的中断分支不出现在分支切换列表")
        with urllib.request.urlopen(f"{srv2.base()}/stats", timeout=10) as resp:
            page = resp.read().decode("utf-8")
        check("中断" in page and "重试续跑" in page, "/stats 展示中断状态与续跑说明")

        # 从同一节点重试
        status, data = fork(18082, bid, 4, "快照中断-重试")
        check(status == 200 and data.get("ok"), "重试请求成功", str(data)[:300])
        res = data.get("result") or {}
        if data.get("ok"):
            check(res["resumed"] is True and res["reused"] == 2
                  and res["rerun"] == 2 and res["verified"] is True,
                  "重试为续跑：复用 2 条完整快照（不计本次），新跑 2 条，校验通过",
                  json.dumps(res, ensure_ascii=False))
            st2 = stats(18082)
            check(st2["total_rerun"] == 4,
                  "两次实跑条数都计入累计：中断 2 + 续跑 2 = 4",
                  f"total={st2['total_rerun']}")
            run_map = {(r["run_index"], r["mode"]): (r["status"], r["rerun"], r["reused"])
                       for r in st2["fork_runs"]}
            map_detail = {f"{idx}:{mode}": val for (idx, mode), val in run_map.items()}
            check(run_map.get((1, "fresh")) == ("interrupted", 2, 0)
                  and run_map.get((2, "resume")) == ("done", 2, 2),
                  "两次实跑在尝试记录中分开列示", json.dumps(map_detail, ensure_ascii=False))
            check(st2["orphan_snapshot_files"] == 0,
                  "续跑完成后残留快照全部登记/覆盖，孤儿清零")
            ok, _ = review_score(18082, res["branch_id"])
            check(ok, "续跑后子分支 #4 数据正确（score=95，无重复/冲突）")
            check(count_fork_buttons(18082, res["branch_id"]) == 5,
                  "续跑分支步骤登记齐全（seq 0..4 共 5 个节点）")
    finally:
        srv2.stop()

    # 完成后再次同卷重启
    srv3 = Server(d, 18082, None, logs / "snap-restart-2.log")
    try:
        st3 = srv3.wait_ready()
        check(st3["total_rerun"] == 4, "续跑完成后再次重启，累计仍为 4")
        child = [r["branch_id"] for r in st3["fork_runs"] if r["mode"] == "resume"][0]
        ok, _ = review_score(18082, child)
        check(ok, "再次重启后续跑分支回看数据仍正确")
    finally:
        srv3.stop()


def scenario_register_crash(base: Path) -> None:
    print("\n=== 场景 B：步骤未登记齐时 SIGKILL -> 同卷重启查统计 -> 同节点重试 ===")
    d = base / "crash-register"
    logs = base / "logs"
    srv = Server(d, 18083, "register_step:2", logs / "reg-crash-1.log")
    try:
        srv.wait_ready()
        bid = main_branch_id(18083)
        setup_parent(18083, bid)
        http_exc = ""
        try:
            status, data = fork(18083, bid, 4, "登记中断线", timeout=20)
            http_exc = f"意外收到响应 status={status} body={str(data)[:200]}"
        except Exception as exc:
            http_exc = f"{type(exc).__name__}: {exc}"
        rc = srv.wait_killed()
        check(rc == -9, "登记阶段故障触发后服务进程被 SIGKILL（返回码 -9）",
              f"rc={rc}; http={http_exc[:160]}")
        print("  中断后磁盘快照文件：")
        print(snapshot_tree(d))
    finally:
        srv.stop()

    srv2 = Server(d, 18083, None, logs / "reg-restart-1.log")
    try:
        st = srv2.wait_ready()
        run = st["fork_runs"][0]
        check(run["status"] == "interrupted" and run["rerun"] == 4,
              "记账逐句耐久：登记中断后仍查到那次实跑 4 条",
              json.dumps(run, ensure_ascii=False)[:300])
        check(st["total_rerun"] == 4 and st["rerun_by_kind"].get("FORK") == 4,
              "累计重跑=4（重放阶段已逐句计入，不依赖末尾登记）")
        check(st["orphan_snapshot_files"] >= 2,
              "第 3/4 条已写快照但步骤未登记 -> 计为 orphan 而非历史副本",
              f"orphan_files={st['orphan_snapshot_files']}")
        # 半登记分支已出现在列表，且只有 0..2 三个节点按钮
        child = run["branch_id"]
        n_buttons = count_fork_buttons(18083, child)
        check(n_buttons == 3, "半登记分支页面只有已登记的 seq 0..2 节点",
              f"buttons={n_buttons}")

        status, data = fork(18083, bid, 4, "登记中断-重试")
        check(status == 200 and data.get("ok"), "重试请求成功", str(data)[:300])
        res = data.get("result") or {}
        if data.get("ok"):
            check(res["resumed"] is True and res["reused"] == 4
                  and res["rerun"] == 0 and res["verified"] is True,
                  "重试续跑复用全部 4 条完整快照、本次实跑 0 条、校验通过",
                  json.dumps(res, ensure_ascii=False))
            st2 = stats(18083)
            check(st2["total_rerun"] == 4,
                  "第一次实跑 4 条保留；第二次 0 条（全复用），累计=4")
            check(st2["orphan_snapshot_files"] == 0, "登记补齐后孤儿清零")
            check(count_fork_buttons(18083, child) == 5, "重试后步骤登记齐全 seq 0..4")
            ok, _ = review_score(18083, child)
            check(ok, "重试后分支 #4 数据正确（score=95）")
    finally:
        srv2.stop()

    srv3 = Server(d, 18083, None, logs / "reg-restart-2.log")
    try:
        st3 = srv3.wait_ready()
        check(st3["total_rerun"] == 4, "完成后再次重启累计仍为 4")
        with urllib.request.urlopen(f"{srv3.base()}/stats", timeout=10) as resp:
            page = resp.read().decode("utf-8")
        check("登记中断-重试" in page or "重试续跑" in page, "重启后统计页仍展示重试记录")
    finally:
        srv3.stop()


def main() -> int:
    ARTIFACT_ROOT.mkdir(parents=True, exist_ok=True)
    (ARTIFACT_ROOT / "logs").mkdir(exist_ok=True)
    print(f"产物目录（数据卷与服务日志）: {ARTIFACT_ROOT}")
    for name, fn in [
        ("normal", scenario_normal),
        ("snapshot_crash", scenario_snapshot_crash),
        ("register_crash", scenario_register_crash),
    ]:
        print(f"\n########## 场景组: {name} ##########")
        try:
            fn(ARTIFACT_ROOT)
        except Exception as exc:
            import traceback
            traceback.print_exc()
            check(False, f"场景组 {name} 未抛异常", repr(exc))

    passed = sum(1 for _, ok, _ in CHECKS if ok)
    failed = len(CHECKS) - passed
    print("\n================ 实测汇总 ================")
    for name, ok, detail in CHECKS:
        print(f"{'PASS' if ok else 'FAIL'}  {name}")
    print(f"\n合计 {passed} 通过 / {failed} 失败，共 {len(CHECKS)} 项检查")
    report = {"artifact_root": str(ARTIFACT_ROOT),
              "passed": passed, "failed": failed,
              "checks": [{"name": n, "ok": o, "detail": d} for n, o, d in CHECKS]}
    (ARTIFACT_ROOT / "result.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"详细结果: {ARTIFACT_ROOT / 'result.json'}")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
