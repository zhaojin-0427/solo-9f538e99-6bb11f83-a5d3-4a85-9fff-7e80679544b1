// 通用交互：提示条、执行语句、分叉、讲义生成
function toast(msg, ok = true) {
  const el = document.getElementById("toast");
  if (!el) return;
  el.textContent = msg;
  el.className = "toast " + (ok ? "ok" : "err");
  clearTimeout(window.__toastTimer);
  window.__toastTimer = setTimeout(() => el.classList.add("hidden"), 3200);
}

async function postJSON(url, body) {
  const resp = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const data = await resp.json();
  if (!resp.ok || !data.ok) {
    throw new Error(data.error || "请求失败");
  }
  return data.result;
}

function setMsg(id, text, ok) {
  const el = document.getElementById(id);
  if (!el) return;
  el.textContent = text;
  el.className = "msg " + (ok ? "ok" : "err");
}

// ---- 执行语句 ----
const btnRun = document.getElementById("btn-run");
if (btnRun) {
  btnRun.addEventListener("click", async () => {
    const sql = document.getElementById("sql-input").value;
    if (!window.CURRENT_BRANCH) return;
    btnRun.disabled = true;
    try {
      const r = await postJSON(
        `/api/branches/${window.CURRENT_BRANCH}/execute`, { sql });
      let text = `成功（步骤 #${r.seq}，${r.action}）`;
      if (r.action === "SELECT") {
        text += `，返回 ${r.query.row_count} 行`;
      } else {
        text += `，影响 ${r.changes} 行`;
      }
      setMsg("run-msg", text, true);
      toast("语句执行成功，已记录新步骤");
      setTimeout(() => window.location.reload(), 700);
    } catch (e) {
      setMsg("run-msg", "失败已回滚：" + e.message, false);
      toast(e.message, false);
      btnRun.disabled = false;
    }
  });
}

// ---- 分叉弹窗（主页与回看页共用）----
let forkBranch = null;
let forkSeq = null;
function openFork(branchId, seq) {
  forkBranch = branchId;
  forkSeq = seq;
  const modal = document.getElementById("fork-modal");
  const seqEl = document.getElementById("fork-seq");
  if (seqEl) seqEl.textContent = "#" + seq;
  const nameEl = document.getElementById("fork-name");
  if (nameEl) nameEl.value = "";
  modal.classList.remove("hidden");
}
function closeFork() {
  document.getElementById("fork-modal").classList.add("hidden");
}
const btnFork = document.getElementById("btn-fork");
if (btnFork) {
  btnFork.addEventListener("click", async () => {
    const name = document.getElementById("fork-name").value;
    btnFork.disabled = true;
    try {
      const r = await postJSON(
        `/api/branches/${forkBranch}/fork/${forkSeq}`, { name });
      let msg;
      if (r.resumed) {
        msg = `重试续跑完成：本次实际重跑 ${r.rerun} 条` +
          `（复用中断前完整快照 ${r.reused} 条，不计本次）` +
          `，校验${r.verified ? "通过" : "失败"}`;
      } else {
        msg = `分叉成功：逐条重放 ${r.rerun} 条语句` +
          `（初始库复制不计），确定性校验${r.verified ? "通过" : "失败"}`;
      }
      toast(msg);
      setTimeout(() => {
        window.location.href = `/?branch=${r.branch_id}`;
      }, 1200);
    } catch (e) {
      toast(e.message, false);
      btnFork.disabled = false;
    }
  });
}

// ---- 讲义生成 ----
const btnHandout = document.getElementById("btn-make-handout");
if (btnHandout) {
  const sel1 = document.getElementById("item-1");
  const sel2 = document.getElementById("item-2");
  const steps = window.SELECT_STEPS || [];
  for (const s of steps) {
    const label = `[${s.branch_name}] #${s.seq} ${s.sql.slice(0, 40)}`;
    sel1.add(new Option(label, JSON.stringify(s)));
    sel2.add(new Option(label, JSON.stringify(s)));
  }
  btnHandout.addEventListener("click", async () => {
    const title = document.getElementById("handout-title").value;
    const a = JSON.parse(sel1.value);
    const b = JSON.parse(sel2.value);
    try {
      const r = await postJSON("/api/handouts", {
        title,
        items: [
          { branch_id: a.branch_id, seq: a.seq },
          { branch_id: b.branch_id, seq: b.seq },
        ],
      });
      setMsg("handout-msg", "讲义已生成并固定内容", true);
      setTimeout(() => {
        window.location.href = `/handouts/${r.handout_id}`;
      }, 700);
    } catch (e) {
      setMsg("handout-msg", e.message, false);
      toast(e.message, false);
    }
  });
}
