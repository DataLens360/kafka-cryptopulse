/* CryptoPulse dashboard: REST for history, WebSockets for live updates. */
const SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT"];
const $ = (id) => document.getElementById(id);
const state = { symbol: "BTCUSDT", prices: {}, wsOpen: 0 };
const fmt = Charts.niceFmt;
const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
const ago = (iso) => { const s = Math.max(0, (Date.now() - new Date(iso)) / 1000); return s < 90 ? `${s.toFixed(0)}s ago` : s < 5400 ? `${(s / 60).toFixed(0)}m ago` : `${(s / 3600).toFixed(1)}h ago`; };

async function api(path) {
  const r = await fetch(path);
  if (!r.ok) throw new Error(`${path}: ${r.status}`);
  return r.json();
}

/* ---------- market cards ---------- */
function renderCards(rows) {
  $("cards").innerHTML = rows.map((r) => {
    const chg = r.change_pct_1h === null ? null : Number(r.change_pct_1h);
    const cls = chg === null ? "" : chg >= 0 ? "up" : "down";
    const arrow = chg === null ? "" : chg >= 0 ? "▲ " : "▼ ";
    if (r.price !== null) state.prices[r.symbol] = Number(r.price);
    return `<button class="card ${r.symbol === state.symbol ? "sel" : ""}" data-sym="${r.symbol}" id="card-${r.symbol}" aria-pressed="${r.symbol === state.symbol}">
      <div class="sym">${r.symbol}</div>
      <div class="price" id="price-${r.symbol}">${r.price === null ? "–" : fmt(Number(r.price))}</div>
      <div class="chg ${cls}">${chg === null ? "no 1h data" : arrow + Math.abs(chg).toFixed(2) + "% (1h)"}</div>
      <div class="meta">${r.trades_last_minute} trades/min · vol ${fmt(Number(r.volume_last_minute))}</div></button>`;
  }).join("");
  document.querySelectorAll(".card").forEach((c) => (c.onclick = () => selectSymbol(c.dataset.sym)));
}
function flash(symbol, up) {
  const el = $("card-" + symbol); if (!el) return;
  el.classList.remove("flash-up", "flash-down"); void el.offsetWidth; el.classList.add(up ? "flash-up" : "flash-down");
}
async function loadCards() { try { renderCards(await api("/api/symbols")); } catch (e) { console.warn(e); } }

function selectSymbol(sym) {
  state.symbol = sym;
  document.querySelectorAll(".card").forEach((c) => { c.classList.toggle("sel", c.dataset.sym === sym); c.setAttribute("aria-pressed", c.dataset.sym === sym); });
  loadCandles(); loadMetrics();
}

/* ---------- candles ---------- */
async function loadCandles() {
  $("candle-title").textContent = `${state.symbol} · 1-minute candles`;
  try {
    const rows = await api(`/api/ohlcv?symbol=${state.symbol}&limit=90`);
    const data = rows.map((r) => ({ t: new Date(r.bucket_start).getTime(), o: +r.open, h: +r.high, l: +r.low, c: +r.close, v: +r.volume, n: r.trade_count }));
    Charts.candles($("candles"), data);
    $("candle-hint").textContent = data.length ? `${data.length} candles · updated ${new Date().toLocaleTimeString()}` : "";
    $("candle-table").innerHTML = table(["Time", "Open", "High", "Low", "Close", "Volume", "Trades"],
      data.slice(-15).reverse().map((d) => [new Date(d.t).toLocaleTimeString(), fmt(d.o), fmt(d.h), fmt(d.l), fmt(d.c), fmt(d.v), d.n]));
  } catch (e) { Charts.candles($("candles"), []); }
}

/* ---------- metrics ---------- */
async function loadMetrics() {
  const w = $("window").value;
  $("metric-title").textContent = `${state.symbol} · ${w}s window metrics`;
  try {
    const rows = (await api(`/api/metrics?symbol=${state.symbol}&window=${w}&limit=80`)).reverse();
    const t = (r) => new Date(r.window_end).getTime();
    Charts.line($("vwap"), rows.map((r) => ({ t: t(r), v: r.vwap === null ? null : +r.vwap })), "--series", "VWAP");
    Charts.line($("vol"), rows.map((r) => ({ t: t(r), v: r.volatility === null ? null : +r.volatility })), "--series2", "volatility %");
    $("metric-table").innerHTML = table(["Window end", "Trades", "Volume", "VWAP", "Return %", "Volatility %"],
      rows.slice(-15).reverse().map((r) => [new Date(r.window_end).toLocaleTimeString(), r.trade_count, fmt(+r.volume), r.vwap === null ? "–" : fmt(+r.vwap), r.return_pct === null ? "–" : r.return_pct, r.volatility === null ? "–" : r.volatility]));
  } catch (e) { Charts.line($("vwap"), [], "--series", ""); Charts.line($("vol"), [], "--series2", ""); }
}

const table = (head, rows) => `<table><thead><tr>${head.map((h) => `<th>${h}</th>`).join("")}</tr></thead><tbody>${rows.map((r) => `<tr>${r.map((c) => `<td>${esc(c)}</td>`).join("")}</tr>`).join("")}</tbody></table>`;

/* ---------- alerts ---------- */
const alertLi = (a) => `<li><span class="badge ${a.severity}">${a.severity === "high" ? "▲▲ " : a.severity === "medium" ? "▲ " : ""}${a.severity.toUpperCase()}</span><div><div class="msg">${esc(a.message)}</div><div class="when">${a.symbol} · ${esc(a.rule)} · ${ago(a.triggered_at)}</div></div></li>`;
async function loadAlerts() {
  const sev = $("sev").value;
  try {
    const rows = await api(`/api/alerts?limit=40${sev ? "&severity=" + sev : ""}`);
    $("alerts").innerHTML = rows.length ? rows.map(alertLi).join("") : `<li class="empty">No alerts yet. They appear when a rule trips.</li>`;
  } catch (e) { $("alerts").innerHTML = `<li class="empty">Could not load alerts.</li>`; }
}
function liveAlert(a) {
  const sev = $("sev").value; if (sev && a.severity !== sev) return;
  const t = { ...a, triggered_at: new Date(a.triggered_at_ms).toISOString() };
  const ul = $("alerts"); if (ul.querySelector(".empty")) ul.innerHTML = "";
  ul.insertAdjacentHTML("afterbegin", alertLi(t));
  while (ul.children.length > 60) ul.lastChild.remove();
}

/* ---------- trade explorer ---------- */
const tradeRow = (t) => `<tr><td>${new Date(t.trade_time).toLocaleTimeString()}</td><td>${t.symbol}</td><td class="num">${fmt(+t.price)}</td><td class="num">${fmt(+t.quantity)}</td><td class="${t.is_buyer_maker ? "sell" : "buy"}">${t.is_buyer_maker ? "▼ sell" : "▲ buy"}</td></tr>`;
async function loadTrades() {
  const s = $("trade-sym").value;
  try { $("trades").innerHTML = (await api(`/api/trades?limit=60${s ? "&symbol=" + s : ""}`)).map(tradeRow).join(""); } catch (e) { /* keep old rows */ }
}
function liveTrade(d) {
  const p = Number(d.price), old = state.prices[d.symbol];
  state.prices[d.symbol] = p;
  const el = $("price-" + d.symbol); if (el) el.textContent = fmt(p);
  if (old !== undefined && p !== old) flash(d.symbol, p > old);
  const s = $("trade-sym").value; if (s && s !== d.symbol) return;
  const tb = $("trades");
  tb.insertAdjacentHTML("afterbegin", tradeRow({ ...d, trade_time: d.trade_time_ms, is_buyer_maker: d.buyer_is_maker }));
  while (tb.rows.length > 60) tb.deleteRow(-1);
}

/* ---------- pipeline health ---------- */
async function loadPipeline() {
  try {
    const p = await api("/api/pipeline");
    const age = (s) => (s === null ? '<span class="stale">no data</span>' : s < 30 ? `<span class="ok">${s.toFixed(0)}s ago</span>` : `<span class="stale">${s < 3600 ? (s / 60).toFixed(1) + "m" : (s / 3600).toFixed(1) + "h"} ago</span>`);
    const tables = Object.entries(p.tables).map(([k, v]) => `<div class="row"><span>${k}</span><span>${v.rows.toLocaleString()} rows · ${age(v.age_seconds)}</span></div>`).join("");
    let kafka;
    if (p.kafka.error) kafka = `<div class="bad">Kafka unreachable: ${esc(p.kafka.error)}</div>`;
    else {
      kafka = Object.entries(p.kafka.topics || {}).map(([k, v]) => `<div class="row"><span>${k.replace("crypto.", "")}</span><span>${v.messages.toLocaleString()} msgs</span></div>`).join("");
      kafka += Object.entries(p.kafka.groups || {}).map(([k, v]) => `<div class="row"><span>${k.replace("cryptopulse-", "")}</span><span class="${!v.has_committed ? "stale" : v.lag > 1000 ? "bad" : "ok"}">${v.has_committed ? "lag " + v.lag.toLocaleString() : "not started"}</span></div>`).join("");
    }
    const w = p.websocket;
    $("pipeline").innerHTML = `<div class="box"><h3>PostgreSQL</h3>${tables}</div><div class="box"><h3>Kafka topics &amp; consumer lag</h3>${kafka}</div>
      <div class="box"><h3>Live connections</h3><div class="row"><span>trades</span><span>${w.clients.trades} clients</span></div><div class="row"><span>metrics</span><span>${w.clients.metrics}</span></div><div class="row"><span>alerts</span><span>${w.clients.alerts}</span></div><div class="row"><span>dropped (slow clients)</span><span>${w.dropped}</span></div></div>
      <div class="box"><h3>API</h3><div class="row"><span>requests</span><span>${p.api.requests}</span></div><div class="row"><span>average</span><span>${p.api.avg_ms} ms</span></div><div class="row"><span>slowest</span><span>${p.api.slowest_ms} ms</span></div></div>`;
    $("pipe-hint").textContent = "refreshed " + new Date().toLocaleTimeString();
  } catch (e) { $("pipeline").innerHTML = `<div class="bad">API not reachable.</div>`; }
}

/* ---------- live sockets with auto-reconnect ---------- */
function connect(channel, onMsg) {
  let delay = 1000;
  const open = () => {
    const ws = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws/${channel}`);
    ws.onopen = () => { delay = 1000; state.wsOpen++; setStatus(); };
    ws.onmessage = (e) => { const m = JSON.parse(e.data); if (m.type !== "ping") onMsg(m.data); };
    ws.onclose = () => { state.wsOpen = Math.max(0, state.wsOpen - 1); setStatus(); setTimeout(open, delay); delay = Math.min(delay * 2, 15000); };
    ws.onerror = () => ws.close();
  };
  open();
}
function setStatus() {
  const el = $("status");
  el.className = "status " + (state.wsOpen >= 3 ? "live" : state.wsOpen > 0 ? "" : "down");
  $("status-text").textContent = state.wsOpen >= 3 ? "live" : state.wsOpen > 0 ? "partly connected" : "disconnected, retrying…";
}

/* ---------- boot ---------- */
$("trade-sym").innerHTML += SYMBOLS.map((s) => `<option>${s}</option>`).join("");
$("window").onchange = loadMetrics; $("sev").onchange = loadAlerts; $("trade-sym").onchange = loadTrades;
loadCards().then(() => { loadCandles(); loadMetrics(); });
$("pipeline").innerHTML = `<div class="hint">loading…</div>`;
loadAlerts(); loadTrades(); loadPipeline();
setInterval(loadCards, 10000); setInterval(loadCandles, 10000); setInterval(loadMetrics, 10000); setInterval(loadPipeline, 5000);
connect("trades", liveTrade);
connect("alerts", liveAlert);
connect("metrics", (m) => { if (m.symbol === state.symbol && String(m.window_seconds) === $("window").value) loadMetrics(); });
