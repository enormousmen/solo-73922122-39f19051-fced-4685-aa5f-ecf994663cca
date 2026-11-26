/* 测温终端端口池调度台 —— 纯原生 JS，无外部依赖 */
"use strict";

const state = {
  data: null,
  online: false,
  drafts: {},
  openDetails: new Set(),
  orchBusy: false,
};

const $ = (sel, root = document) => root.querySelector(sel);
const instanceList = $("#instance-list");
const eventLog = $("#event-log");

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function esc(value) {
  if (value === null || value === undefined) return "";
  return String(value)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function fmtTime(ts) {
  if (!ts) return "";
  const d = new Date(ts * 1000);
  return d.toLocaleTimeString("zh-CN", { hour12: false }) +
    "." + String(d.getMilliseconds()).padStart(3, "0").slice(0, 3);
}

function shortId(id) {
  return id && id.length > 10 ? id.slice(0, 9) + "…" : id;
}

async function api(method, url, body) {
  const opts = { method, headers: {} };
  if (body !== undefined) {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body);
  }
  const resp = await fetch(url, opts);
  let data = null;
  try {
    data = await resp.json();
  } catch {
    data = null;
  }
  if (!resp.ok) {
    const detail = data && data.detail ? data.detail : `HTTP ${resp.status}`;
    throw new Error(typeof detail === "string" ? detail : JSON.stringify(detail));
  }
  return data;
}

/* ---------------- toast ---------------- */
function toast(message, kind = "info", timeout = 4200) {
  let box = $("#toast-box");
  if (!box) {
    box = document.createElement("div");
    box.id = "toast-box";
    box.style.cssText =
      "position:fixed;right:18px;bottom:18px;z-index:99;display:flex;flex-direction:column;gap:8px;max-width:420px";
    document.body.appendChild(box);
  }
  const el = document.createElement("div");
  const colors = {
    info: ["rgba(56,189,248,.16)", "rgba(56,189,248,.5)", "#bae6fd"],
    success: ["rgba(34,197,94,.16)", "rgba(34,197,94,.5)", "#bbf7d0"],
    error: ["rgba(239,68,68,.16)", "rgba(239,68,68,.55)", "#fecaca"],
  };
  const [bg, border, fg] = colors[kind] || colors.info;
  el.style.cssText = `background:${bg};border:1px solid ${border};color:${fg};padding:10px 14px;border-radius:10px;font-size:13px;backdrop-filter:blur(6px);box-shadow:0 10px 30px rgba(0,0,0,.4);cursor:pointer`;
  el.textContent = message;
  el.title = "点击关闭";
  el.onclick = () => el.remove();
  box.appendChild(el);
  if (timeout > 0) setTimeout(() => el.remove(), timeout);
}

/* ---------------- polling ---------------- */
async function refresh() {
  try {
    const data = await api("GET", "/api/state");
    state.data = data;
    state.online = true;
  } catch (err) {
    state.online = false;
    setHealth(false);
    return null;
  }
  render();
  setHealth(true);
  return state.data;
}

function setHealth(ok) {
  const pill = $("#health-pill");
  if (ok) {
    pill.className = "pill pill-ok";
    pill.textContent = "● 调度服务在线";
  } else {
    pill.className = "pill pill-bad";
    pill.textContent = "● 连接失败，重试中";
  }
}

/* ---------------- top-level render ---------------- */
function render() {
  const d = state.data;
  if (!d) return;
  $("#pool-spec").textContent = `PORT_POOL=${d.settings.pool_spec} · 共 ${d.settings.pool.length} 端口`;
  renderCounts(d.counts);
  renderPortPool(d.ports);
  renderPortSelects(d);
  renderOccupiers(d.occupiers);
  renderInstances(d.instances);
  renderEventLog(d.events);
}

const STATE_LABELS = {
  starting: ["启动中", true],
  waiting_ready: ["等待就绪", true],
  verifying: ["两路实测中", true],
  ready: ["已就绪 · 端口交付", false],
  stopping: ["停止回收中", true],
  stopped: ["已停止 · 端口归还", false],
  failed: ["启动失败 · 端口归还", false],
  timeout: ["就绪超时 · 端口归还", false],
  reap_lost: ["退出未确认 · 端口冻结", false],
};

function renderCounts(counts) {
  const order = ["ready", "waiting_ready", "verifying", "starting", "stopping", "reap_lost", "timeout", "failed", "stopped"];
  const parts = order
    .filter((k) => counts[k])
    .map((k) => `<span class="count-tag">${STATE_LABELS[k][0]} <b>${counts[k]}</b></span>`);
  $("#instance-counts").innerHTML = parts.join("") || '<span class="count-tag">暂无实例</span>';
}

/* ---------------- port pool ---------------- */
function renderPortPool(ports) {
  $("#port-pool").innerHTML = ports
    .map((p) => {
      const proto = p.occupier_protos.length ? p.occupier_protos.map((x) => x.toUpperCase()).join("+") : "";
      const stateText = {
        free: "空闲",
        allocated: p.owner_state === "ready" ? "使用中" : "启动中",
        delivered: "已交付",
        occupied: "被占用",
        frozen: "冻结·退出未确认",
      }[p.state];
      const title = p.state === "frozen"
        ? `上一实例${p.frozen_name ? `（${p.frozen_name}）` : ""}接收器退出未确认，确认退出前不分配`
        : (p.owner_name || "");
      return `<div class="port-chip ${esc(p.state)}" title="${esc(title)}">
        <span class="p-num">${p.port}</span>
        <span class="p-state">${stateText}</span>
        ${proto ? `<span class="p-proto">⚠ ${proto}</span>` : ""}
      </div>`;
    })
    .join("");
}

function portSelectSignature(d) {
  return d.ports
    .map((p) => [p.port, p.state, p.owner_instance || "", p.occupier_protos.join("+")].join(":"))
    .join("|");
}
let lastPortSig = "";
function renderPortSelects(d) {
  const sig = portSelectSignature(d);
  if (sig === lastPortSig) return;
  lastPortSig = sig;

  const startSel = $("#start-port-select");
  const occupySel = $("#occupy-port-select");
  const startVal = startSel.value;
  const occupyVal = occupySel.value;

  startSel.innerHTML =
    '<option value="">自动选择</option>' +
    d.ports
      .map((p) => {
        const frozen = p.state === "frozen";
        const owned = !!p.owner_instance;
        const occ = p.occupier_protos.length ? ` ⚠${p.occupier_protos.join("/").toUpperCase()}占用` : "";
        const frozenTag = frozen ? " 🔒冻结（退出未确认）" : "";
        const owner = p.owner_name ? ` · ${p.owner_name}` : "";
        return `<option value="${p.port}" ${owned || frozen ? "disabled" : ""}>${p.port}${frozenTag}${occ}${owner}</option>`;
      })
      .join("");
  startSel.value = startVal;

  occupySel.innerHTML =
    '<option value="">自动选端口</option>' +
    d.ports
      .map((p) => {
        const occ = p.occupier_protos.length ? `（已占 ${p.occupier_protos.join("/").toUpperCase()}）` : "";
        return `<option value="${p.port}">${p.port}${occ}</option>`;
      })
      .join("");
  occupySel.value = occupyVal;
}

/* ---------------- occupiers ---------------- */
function renderOccupiers(occupiers) {
  const box = $("#occupier-list");
  if (!occupiers.length) {
    box.innerHTML = '<p class="reports-empty">当前没有外部占用。</p>';
    return;
  }
  box.innerHTML = occupiers
    .map(
      (o) => `<div class="occupier-chip">
        <span>⚠ <code>:${o.port}</code> · ${o.protos.map((p) => p.toUpperCase()).join(" + ")} 单路占用中</span>
        <button class="btn btn-small" data-occ-release="${esc(o.id)}">解除占用</button>
      </div>`
    )
    .join("");
}

/* ---------------- instances ---------------- */
function captureFocus() {
  const el = document.activeElement;
  if (el && el.dataset && el.dataset.focusKey) {
    const card = el.closest(".instance-card");
    return {
      id: card ? card.dataset.id : null,
      key: el.dataset.focusKey,
      start: el.selectionStart,
      end: el.selectionEnd,
    };
  }
  return null;
}
function restoreFocus(snap) {
  if (!snap || !snap.id) return;
  const el = instanceList.querySelector(
    `.instance-card[data-id="${CSS.escape(snap.id)}"] [data-focus-key="${snap.key}"]`
  );
  if (el) {
    el.focus();
    try {
      el.setSelectionRange(snap.start, snap.end);
    } catch {
      /* number input 不支持 setSelectionRange */
    }
  }
}

function verifyChips(rec) {
  const v = rec.verification;
  if (!v) {
    if (["verifying", "waiting_ready", "starting"].includes(rec.state)) {
      return '<span class="verify-chip"><span class="spin">◌</span>等待两路实测…</span>';
    }
    return '<span class="verify-chip">UDP/TCP 实测未完成</span>';
  }
  const chip = (r, label) => {
    if (!r) return "";
    const cls = r.ok ? "ok" : "bad";
    const icon = r.ok ? "✓" : "✗";
    const detail = r.ok
      ? `回报 <code>${esc(shortId(r.reply_instance))}</code> · nonce✓ · ${r.rtt_ms}ms`
      : esc(r.error || "失败");
    return `<span class="verify-chip ${cls}">${icon} ${label}：${detail}</span>`;
  };
  return chip(v.udp, "UDP 上报回路") + chip(v.tcp, "TCP 探活");
}

function attemptView(a) {
  const iconMap = {
    trying: ["◌", ""],
    conflict: ["⚡", "conflict"],
    delivered: ["✓", "delivered"],
    crashed: ["✗", "crashed"],
    readiness_timeout: ["⏱", "readiness_timeout"],
    reap_lost: ["🔒", "reap_lost"],
    verify_failed: ["✗", "verify_failed"],
    spawn_failed: ["✗", "spawn_failed"],
    stopped: ["■", "stopped"],
  };
  const [icon] = iconMap[a.state] || ["•"];
  let title = `尝试端口 ${a.port}`;
  let detail = "";
  const spin = a.state === "trying" ? '<span class="spin">◌</span> ' : `${icon} `;

  if (a.state === "trying") {
    title = `端口 ${a.port}：子进程启动 / 绑定中（${a.bind_order}）`;
  } else if (a.state === "conflict") {
    const c = a.conflict || {};
    const released = (c.released || []).join("、") || "无";
    title = `端口 ${a.port}：${String(c.path || "?").toUpperCase()} 路绑定冲突（errno ${c.errno || "?"}）`;
    detail = `${esc(c.error || "address already in use")}；已显式释放另一侧：<b>${esc(released)}</b>；进程退出码 ${a.exit_code}，端口归还后另选端口`;
  } else if (a.state === "delivered") {
    const rounds = a.verification ? `，实测第 ${a.verification.rounds} 轮通过` : "";
    title = `端口 ${a.port}：两路实测均回报正确实例号，正式交付${rounds}`;
  } else if (a.state === "crashed") {
    title = `端口 ${a.port}：进程在就绪前退出（code=${a.exit_code}）`;
    detail = esc(a.error || "");
  } else if (a.state === "readiness_timeout") {
    title = `端口 ${a.port}：就绪超时，已强杀回收（code=${a.exit_code}）`;
  } else if (a.state === "reap_lost") {
    title = `端口 ${a.port}：退出未确认，端口冻结不分配（等进程真正退出后自动归还）`;
  } else if (a.state === "verify_failed") {
    title = `端口 ${a.port}：两路实测未通过（code=${a.exit_code}）`;
  } else if (a.state === "spawn_failed") {
    title = `端口 ${a.port}：子进程拉起失败`;
    detail = esc(a.error || "");
  } else if (a.state === "stopped") {
    title = `端口 ${a.port}：手动停止，已确认退出（code=${a.exit_code}）`;
  }
  return `<div class="attempt ${esc(a.state)}">
    <span class="a-port">${spin}</span>
    <div class="a-body">
      <div class="a-title">${esc(title)}</div>
      ${detail ? `<div class="a-detail">${detail}</div>` : ""}
    </div>
  </div>`;
}

function reportView(r) {
  let body = r.raw;
  try {
    if (r.parsed && (r.parsed.temperature_c !== undefined || r.parsed.message)) {
      body = `🌡 ${r.parsed.temperature_c ?? "?"}℃ ${r.parsed.message ? "· " + r.parsed.message : ""}`;
    }
  } catch { /* ignore */ }
  return `<div class="report-item">
    <span>#${r.seq} ${esc(body).slice(0, 160)}</span>
    <span class="r-meta">${esc(r.source)} · ${fmtTime(r.at)}</span>
  </div>`;
}

function renderInstances(instances) {
  const focusSnap = captureFocus();
  const tpl = $("#instance-card-template");

  if (!instances.length) {
    instanceList.innerHTML =
      '<p class="empty-hint">还没有实例。点左侧「并行启动 3 份」或任一演示按钮开始。</p>';
    return;
  }

  instanceList.innerHTML = "";
  for (const rec of instances) {
    const node = tpl.content.firstElementChild.cloneNode(true);
    node.dataset.id = rec.id;
    node.classList.add(`state-${rec.state}`);

    $(".ic-seq", node).textContent = `#${rec.seq}`;
    $(".ic-name", node).textContent = rec.name;
    $(".ic-id", node).textContent = rec.id;

    const [label, spinning] = STATE_LABELS[rec.state] || [rec.state, false];
    const badge = $(".state-badge", node);
    badge.className = `state-badge ${rec.state}`;
    badge.innerHTML = `${spinning ? '<span class="spin">◌</span>' : ""}${esc(label)}`;

    const dp = $(".dp-value", node);
    if (rec.delivered_port) {
      dp.textContent = rec.delivered_port;
      dp.className = "dp-value delivered";
    } else if (rec.state === "reap_lost") {
      dp.textContent = "端口冻结未还";
      dp.className = "dp-value pending";
      dp.style.color = "#f87171";
    } else if (["failed", "timeout", "stopped"].includes(rec.state)) {
      dp.textContent = rec.port ? `端口 ${rec.port} 已归还` : "端口已归还";
      dp.className = "dp-value pending";
      dp.style.color = "";
    } else if (rec.port) {
      dp.textContent = `${rec.port} 尝试中…`;
      dp.className = "dp-value pending";
      dp.style.color = "";
    } else {
      dp.textContent = "调度中…";
      dp.className = "dp-value pending";
      dp.style.color = "";
    }

    $(".ic-meta", node).innerHTML = [
      rec.pid ? `PID <code>${rec.pid}</code>` : "",
      `绑定顺序 <code>${esc(rec.bind_order)}</code>`,
      rec.fail_mode ? `故障模式 <code>${esc(rec.fail_mode)}</code>` : "",
      rec.ready_delay ? `慢启动 <code>${rec.ready_delay}s</code>` : "",
    ]
      .filter(Boolean)
      .join("");

    $(".verify-row", node).innerHTML = verifyChips(rec);
    $(".attempts", node).innerHTML = rec.attempts.map(attemptView).join("");

    const reportsBox = $(".reports", node);
    reportsBox.innerHTML = rec.reports.length
      ? rec.reports.map(reportView).join("")
      : '<span class="reports-empty">暂无 UDP 上报 —— 填个温度，点「发一条 UDP 上报」实测。</span>';

    const tempInput = $(".report-temp", node);
    const msgInput = $(".report-msg", node);
    tempInput.value = state.drafts[`${rec.id}:temp`] || "";
    msgInput.value = state.drafts[`${rec.id}:msg`] || "";

    const stopBtn = $('[data-action="stop"]', node);
    const dismissBtn = $('[data-action="dismiss"]', node);
    if (["stopped", "failed", "timeout", "reap_lost"].includes(rec.state)) {
      stopBtn.hidden = true;
      dismissBtn.hidden = false;
    } else {
      stopBtn.disabled = rec.state === "stopping";
    }

    const errP = $(".ic-error", node);
    if (rec.error) {
      errP.hidden = false;
      errP.textContent = "⚠ " + rec.error;
    }

    const details = $(".ic-events details", node) || $("details.ic-events", node);
    if (state.openDetails.has(rec.id)) details.open = true;
    const evList = $(".ic-event-list", node);
    const lines = [];
    for (const e of rec.events.slice(-40)) {
      lines.push(
        `<div class="ic-event-line ${esc(e.level || "")}">${fmtTime(e.ts)} ${esc(e.message || e.event || JSON.stringify(e))}</div>`
      );
    }
    for (const a of rec.attempts) {
      for (const line of a.stderr_tail.slice(-8)) {
        lines.push(`<div class="ic-event-line debug">${fmtTime(a.started_at)} [stderr] ${esc(line)}</div>`);
      }
    }
    evList.innerHTML = lines.join("") || '<span class="reports-empty">暂无实例事件</span>';

    instanceList.appendChild(node);
  }
  restoreFocus(focusSnap);
}

/* ---------------- global event log ---------------- */
let logScrollTop = 0;
function renderEventLog(events) {
  const auto = $("#autoscroll").checked;
  if (!auto) logScrollTop = eventLog.scrollTop;
  eventLog.innerHTML = events
    .map(
      (e) => `<div class="log-line ${esc(e.level || "info")}">
      <span class="log-time">${fmtTime(e.ts)}</span>
      <span class="log-badge">${esc(e.level || "info")}</span>
      <span class="log-msg">${esc(e.message)}</span>
    </div>`
    )
    .join("");
  if (auto) {
    eventLog.scrollTop = eventLog.scrollHeight;
  } else {
    eventLog.scrollTop = logScrollTop;
  }
}

/* ---------------- orchestration helpers ---------------- */
async function waitInstance(id, predicate, timeoutMs = 25000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const d = await refresh();
    const rec = d && d.instances.find((x) => x.id === id);
    if (rec && predicate(rec)) return rec;
    await sleep(650);
  }
  throw new Error(`等待实例 ${id} 达到预期状态超时（${timeoutMs / 1000}s）`);
}

function setOrchStatus(text, kind = "info") {
  const el = $("#demo-orchestrate-status");
  el.hidden = !text;
  el.className = "orchestrate-status" + (kind !== "info" ? " " + kind : "");
  el.textContent = text;
}

async function guardButton(btn, fn, busyText = "执行中…") {
  if (btn.disabled) return;
  const original = btn.textContent;
  btn.disabled = true;
  btn.textContent = busyText;
  try {
    await fn();
  } catch (err) {
    toast("操作失败：" + err.message, "error", 7000);
  } finally {
    btn.disabled = false;
    btn.textContent = original;
    refresh();
  }
}

/* ---------------- event bindings ---------------- */
$("#refresh-btn").addEventListener("click", () => refresh());

$("#start-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const fd = new FormData(e.target);
  const body = {
    bind_order: fd.get("bind_order"),
    ready_delay: Number(fd.get("ready_delay") || 0),
  };
  const port = fd.get("port");
  if (port) body.port = Number(port);
  const failMode = fd.get("fail_mode");
  if (failMode) body.fail_mode = failMode;
  const rt = fd.get("ready_timeout");
  if (rt) body.ready_timeout = Number(rt);
  try {
    const rec = await api("POST", "/api/instances", body);
    toast(`已创建 ${rec.id}，正在启动…`, "success");
    refresh();
  } catch (err) {
    toast("启动失败：" + err.message, "error", 7000);
  }
});

$("#occupy-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const fd = new FormData(e.target);
  const body = { proto: fd.get("proto") };
  const port = fd.get("port");
  if (port) body.port = Number(port);
  try {
    const occ = await api("POST", "/api/occupiers", body);
    toast(`已在端口 ${occ.port} 占用 ${occ.protos.join("/").toUpperCase()}`, "success");
    refresh();
  } catch (err) {
    toast("占用失败：" + err.message, "error", 7000);
  }
});

document.addEventListener("click", async (e) => {
  const occBtn = e.target.closest("[data-occ-release]");
  if (occBtn) {
    occBtn.disabled = true;
    try {
      await api("DELETE", `/api/occupiers/${occBtn.dataset.occRelease}`);
      toast("占用已解除", "success");
      refresh();
    } catch (err) {
      toast("解除失败：" + err.message, "error");
      occBtn.disabled = false;
    }
  }

  const demoBtn = e.target.closest("[data-action='demo-conflict'],[data-action='demo-parallel'],[data-action='demo-reuse']");
  if (demoBtn) {
    const action = demoBtn.dataset.action;
    await guardButton(demoBtn, async () => {
      if (action === "demo-conflict") {
        const proto = demoBtn.dataset.proto;
        const order = demoBtn.dataset.order;
        const occ = await api("POST", "/api/occupiers", { proto });
        toast(`已单路占用 ${proto.toUpperCase()}/${occ.port}，调度器应先撞冲突再换端口`, "info", 6000);
        await api("POST", "/api/instances", {
          port: occ.port, // 首试该确定被占用的端口，冲突后由调度器自动另选
          bind_order: order,
          name: `单路冲突演示·${proto.toUpperCase()}被占`,
        });
        await sleep(300);
        refresh();
      } else if (action === "demo-parallel") {
        await Promise.all([
          api("POST", "/api/instances", { ready_delay: 3, name: "并行A·慢启动3秒" }),
          api("POST", "/api/instances", { name: "并行B·快份" }),
          api("POST", "/api/instances", { name: "并行C·快份" }),
        ]);
        toast("三份实例已并行拉起：快份会先交付，慢份仍在等待就绪", "success", 6000);
        refresh();
      } else if (action === "demo-reuse") {
        await runReuseDemo(demoBtn.dataset.mode);
      }
    }, "演示进行中…");
  }
});

async function runReuseDemo(mode) {
  setOrchStatus(`① 挑选完全空闲的端口，创建「${mode === "hang" ? "挂起超时" : "启动崩溃"}」失败份…`);
  const snap = await refresh();
  const freePortInfo = snap && snap.ports.find((p) => p.state === "free");
  const reqBody = {
    fail_mode: mode,
    ready_timeout: mode === "hang" ? 2 : undefined,
    name: `重用演示·${mode === "hang" ? "超时份" : "崩溃份"}`,
  };
  if (freePortInfo) reqBody.port = freePortInfo.port;
  const failRec = await api("POST", "/api/instances", reqBody);

  let inst = await waitInstance(failRec.id, (x) => x.port != null, 6000);
  const p = inst.port;
  setOrchStatus(`② 失败份占用预留端口 ${p}，等待子进程回收与端口归还…`);

  inst = await waitInstance(failRec.id, (x) => ["timeout", "failed"].includes(x.state), 16000);
  setOrchStatus(`③ 已确认终态「${STATE_LABELS[inst.state][0]}」，端口 ${p} 已归还。用同一端口启动成功份…`);

  const okRec = await api("POST", "/api/instances", { port: p, name: "重用演示·成功份" });
  const good = await waitInstance(okRec.id, (x) => x.state === "ready", 25000);
  setOrchStatus(
    `④ 完成：端口 ${p} 回收后被成功份重用并交付（UDP/TCP 均回报 ${shortId(good.id)}，实测 ${good.verification.rounds} 轮通过）。`,
    "success"
  );
  toast(`失败后重用成功：同一端口 ${p} 已交付给 ${good.id}`, "success", 6000);
}

/* 实例卡片内按钮（事件委托） */
instanceList.addEventListener("click", async (e) => {
  const btn = e.target.closest("button[data-action]");
  if (!btn) return;
  const card = btn.closest(".instance-card");
  const id = card && card.dataset.id;
  if (!id) return;
  const action = btn.dataset.action;

  if (action === "stop") {
    await guardButton(btn, async () => {
      await api("POST", `/api/instances/${id}/stop`);
      toast("已停止：子进程确认退出，端口归还", "success");
      refresh();
    }, "等待退出…");
  } else if (action === "dismiss") {
    await guardButton(btn, async () => {
      await api("DELETE", `/api/instances/${id}`);
      state.openDetails.delete(id);
      refresh();
    }, "清除中…");
  } else if (action === "send-report") {
    await guardButton(btn, async () => {
      const temp = card.querySelector(".report-temp").value;
      const msg = card.querySelector(".report-msg").value;
      const body = {};
      if (temp !== "") body.temperature_c = Number(temp);
      if (msg.trim()) body.message = msg.trim();
      const result = await api("POST", `/api/instances/${id}/report`, body);
      if (result.ok) {
        toast(`UDP 上报已被接收并 ACK（${result.rtt_ms}ms）`, "success");
        card.querySelector(".report-msg").value = "";
        state.drafts[`${id}:msg`] = "";
      } else {
        toast("上报未获确认：" + (result.error || "未知错误"), "error", 6000);
      }
      await refresh();
    }, "发送中…");
  }
});

/* 草稿保存，避免轮询重绘丢输入 */
instanceList.addEventListener("input", (e) => {
  const el = e.target;
  if (el.dataset && el.dataset.focusKey) {
    const card = el.closest(".instance-card");
    if (card) state.drafts[`${card.dataset.id}:${el.dataset.focusKey}`] = el.value;
  }
});

/* <details> 展开状态保持（toggle 不冒泡，用捕获） */
instanceList.addEventListener(
  "toggle",
  (e) => {
    const det = e.target;
    if (det instanceof HTMLDetailsElement) {
      const card = det.closest(".instance-card");
      if (!card) return;
      if (det.open) state.openDetails.add(card.dataset.id);
      else state.openDetails.delete(card.dataset.id);
    }
  },
  true
);

$("#autoscroll").addEventListener("change", () => {
  if ($("#autoscroll").checked) eventLog.scrollTop = eventLog.scrollHeight;
});

refresh();
setInterval(refresh, 1000);
