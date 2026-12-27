// Dashboard
// opens one websocket to /ws. the server sends a message every time
// a worker finishes a batch, and we redraw the page. no polling.

const COLORS = { Bitcoin: "orange", Ethereum: "purple", Solana: "teal", Gold: "goldenrod" };
const TOPICS = ["all", "economy", "gold", "inflation", "crypto", "tech"];

let socket = null;
let eventCount = 0;
let topic = "all";
let paused = false;
let waitingEvents = [];   // events that came while paused
let lastSummary = null;

// headlines come from outside, so make < > & " safe before putting them in the page
function esc(text) {
  const div = document.createElement("div");
  div.textContent = text || "";
  return div.innerHTML.replace(/"/g, "&quot;");
}

// ---------- websocket ----------

function connect() {
  socket = new WebSocket("ws://" + location.host + "/ws");

  socket.onopen = function () {
    showStatus();
  };

  socket.onmessage = function (msg) {
    const data = JSON.parse(msg.data);
    lastSummary = data.summary;
    if (data.type === "event") {
      eventCount++;
      document.getElementById("events").textContent = eventCount;
    }

    if (paused) {
      if (data.type === "event") waitingEvents.push(data.event);
      showStatus();
      return;
    }
    if (data.type === "event") addAlert(data.event);
    drawPage(data.summary);
  };

  socket.onclose = function () {
    showStatus();
    setTimeout(connect, 2000);   // try again after 2 seconds
  };
}

function showStatus() {
  const dot = document.getElementById("dot");
  const text = document.getElementById("status-text");
  if (!socket || socket.readyState !== WebSocket.OPEN) {
    dot.className = "dot off";
    text.textContent = "Disconnected, reconnecting...";
  } else if (paused) {
    dot.className = "dot paused";
    text.textContent = "Paused (" + waitingEvents.length + " new events)";
  } else {
    dot.className = "dot on";
    text.textContent = "Live via WebSocket";
  }
}

// ---------- demo buttons ----------

document.getElementById("pause-btn").onclick = function () {
  paused = !paused;
  this.textContent = paused ? "Resume stream" : "Pause stream";
  if (!paused) {
    waitingEvents.forEach(addAlert);   // show what we missed
    waitingEvents = [];
    drawPage(lastSummary);
  }
  showStatus();
};

document.getElementById("drop-btn").onclick = function () {
  socket.close();   // onclose will reconnect by itself
};

// ---------- draw everything ----------

function drawPage(s) {
  if (!s) return;
  document.getElementById("total-news").textContent = s.total_news;
  document.getElementById("done").textContent = s.batches.done || 0;
  document.getElementById("waiting").textContent = (s.batches.pending || 0) + (s.batches.processing || 0);
  document.getElementById("failed").textContent = s.batches.failed || 0;
  if (s.last_update) {
    document.getElementById("last-update").textContent = new Date(s.last_update).toLocaleTimeString();
  }

  // price boxes
  let html = "";
  for (const p of s.prices) {
    const change = p.change_24h || 0;
    const arrow = change >= 0 ? "▲" : "▼";
    const cls = p.move_level === "big move" ? "box alert" : "box";
    html += `<div class="${cls}">
      <span>${p.asset}</span>
      <b>$${Number(p.price_usd).toLocaleString()}</b>
      <span class="${change >= 0 ? "up" : "down"}">${arrow} ${Math.abs(change).toFixed(2)}% (24h)</span>
      <span class="small">${p.move_level}</span>
    </div>`;
  }
  document.getElementById("prices").innerHTML = html || "<p class='small'>Waiting for prices...</p>";

  // inflation boxes
  html = "";
  for (const i of s.inflation) {
    html += `<div class="box"><span>${i.country}</span><b>${i.inflation_pct.toFixed(1)}%</b>
      <span class="small">year ${i.year}</span></div>`;
  }
  document.getElementById("inflation").innerHTML = html;

  drawTopicButtons(s.topics, s.total_news);
  drawChart(s.history);
  loadNewsAndBatches();
}

// line chart in plain svg.
// bitcoin is ~90000 and solana ~150, so we show % change from the first point
// to fit all lines on one chart
function drawChart(history) {
  const W = 600, H = 250, pad = 40;
  const maxPct = 10;   // y axis from -10% to +10%
  const y = (pct) => H / 2 - (pct / maxPct) * (H / 2 - 10);

  let svg = "";
  // dashed red lines at +5% and -5% = "big move"
  svg += `<line x1="${pad}" x2="${W}" y1="${y(5)}" y2="${y(5)}" class="limit"/>`;
  svg += `<line x1="${pad}" x2="${W}" y1="${y(-5)}" y2="${y(-5)}" class="limit"/>`;
  svg += `<line x1="${pad}" x2="${W}" y1="${y(0)}" y2="${y(0)}" class="zero"/>`;
  svg += `<text x="0" y="${y(5) + 4}">+5%</text><text x="0" y="${y(0) + 4}">0%</text><text x="0" y="${y(-5) + 4}">-5%</text>`;

  let legend = "";
  for (const asset of Object.keys(COLORS)) {
    const points = history.filter((h) => h.asset === asset);
    if (points.length === 0) continue;
    const first = points[0].price_usd;
    const step = (W - pad) / Math.max(points.length - 1, 1);
    const coords = points.map((p, i) => {
      let pct = (p.price_usd / first - 1) * 100;
      pct = Math.max(-maxPct, Math.min(maxPct, pct));   // keep inside the chart
      return (pad + i * step) + "," + y(pct);
    });
    svg += `<polyline points="${coords.join(" ")}" fill="none" stroke="${COLORS[asset]}" stroke-width="2"/>`;
    legend += `<span style="color:${COLORS[asset]}">■ ${asset}</span> `;
  }
  document.getElementById("chart").innerHTML = svg;
  document.getElementById("legend").innerHTML = legend + "<span class='down'>- - big move (5%)</span>";
}

function addAlert(event) {
  const time = new Date().toLocaleTimeString();
  const list = document.getElementById("alerts");
  let lines = [];
  if (event.type === "batch_failed") {
    lines.push(`<span class="down">Dead-letter:</span> ${event.batch_id}`);
  } else {
    lines.push(`${event.batch_id}: ${event.rows} rows (${event.worker})`);
    for (const m of event.big_moves || []) {
      lines.push(`<span class="down">Big move:</span> ${m.asset} ${m.change_24h}% in 24h`);
    }
  }
  for (const line of lines) {
    const li = document.createElement("li");
    li.innerHTML = `<span class="small">${time}</span> ${line}`;
    list.prepend(li);
  }
  while (list.children.length > 30) list.lastChild.remove();
}

function drawTopicButtons(counts, total) {
  let html = "";
  for (const t of TOPICS) {
    const n = t === "all" ? total : counts[t];
    html += `<button class="${t === topic ? "active" : ""}" onclick="pickTopic('${t}')">${t} (${n})</button> `;
  }
  document.getElementById("topics").innerHTML = html;
}

function pickTopic(t) {
  topic = t;
  drawPage(lastSummary);
}

// news list and batch table come from the REST api.
// we only call it after the websocket tells us something changed
async function loadNewsAndBatches() {
  const news = await fetch("/api/news?limit=25&topic=" + topic).then((r) => r.json());
  const batches = await fetch("/api/batches?limit=10").then((r) => r.json());

  let html = "";
  for (const n of news) {
    const title = n.url ? `<a href="${esc(n.url)}" target="_blank">${esc(n.headline)}</a>` : esc(n.headline);
    html += `<li><span class="tag">${n.topic}</span> ${title}
      <div class="small">${esc(n.publisher || n.source)} · ${new Date(n.published_at).toLocaleString()}</div></li>`;
  }
  document.getElementById("news").innerHTML = html || "<li class='small'>No headlines yet.</li>";

  html = "";
  for (const b of batches) {
    html += `<tr><td>${b.batch_id}</td><td>${b.source}</td><td class="${b.status}">${b.status}</td>
      <td>${b.attempts}</td><td>${b.rows_written}</td><td>${esc((b.error || "").slice(0, 50))}</td></tr>`;
  }
  document.getElementById("batches").innerHTML = html;
}

connect();
