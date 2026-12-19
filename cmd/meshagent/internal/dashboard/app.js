const byId = id => document.getElementById(id);
const labels = {online:"已连接", connecting:"连接中", stale:"心跳超时", reconnecting:"正在重连", unavailable:"本机代理不可用"};
const badgeClass = {online:"text-bg-success", connecting:"text-bg-primary", stale:"text-bg-warning", reconnecting:"text-bg-danger", unavailable:"text-bg-danger"};
const clock = t => new Date(t).toLocaleTimeString("zh-CN", {hour12:false});
let previous, reply, busy = false;

function record(text, time, state) {
  const row = document.createElement("li");
  row.className = "list-group-item d-flex align-items-center gap-2";
  row.dataset.state = state;
  const stamp = document.createElement("time");
  stamp.className = "text-body-secondary";
  stamp.textContent = clock(time);
  row.append(text, stamp);
  const list = byId("events");
  list.prepend(row);
  if (list.children.length > 30) list.lastChild.remove();
}

function render(data) {
  const {state, lastReply, heartbeatSeconds} = data;
  document.body.dataset.state = state;
  const badge = byId("status");
  badge.textContent = labels[state] || state;
  badge.className = "badge rounded-pill px-3 py-2 " + (badgeClass[state] || "text-bg-secondary");
  byId("updated").textContent = state === "unavailable" ? "读取失败 · 自动重试中" : "更新于 " + clock(Date.now());
  byId("name").textContent = data.name || "本机";
  byId("host").textContent = data.host || "云端服务";
  byId("mode").textContent = !data.host ? "—" : data.monitorOnly ? "仅监测" : "任务执行";
  byId("last").textContent = lastReply ? clock(lastReply) : "—";
  byId("age").textContent = lastReply ? Math.max(0, Math.floor((Date.now()-lastReply)/1000)) + " 秒" : "—";
  byId("interval").textContent = heartbeatSeconds ? heartbeatSeconds + " 秒" : "—";
  if (state !== previous) record(labels[state] || state, Date.now(), state);
  else if (state === "online" && lastReply !== reply) record("收到云端心跳回执", lastReply, state);
  previous = state;
  reply = lastReply;
}

async function refresh() {
  if (busy) return;
  busy = true;
  try {
    const response = await fetch("/api/status", {signal:AbortSignal.timeout(3000)});
    if (!response.ok) throw Error();
    render(await response.json());
  } catch {
    render({state:"unavailable"});
  } finally {
    busy = false;
  }
}
byId("refresh").onclick = () => {
  byId("refresh").querySelector("svg").animate([{transform:"rotate(0)"},{transform:"rotate(360deg)"}],400);
  refresh();
};
byId("clear").onclick = () => byId("events").replaceChildren();
refresh();
setInterval(refresh,1000);
