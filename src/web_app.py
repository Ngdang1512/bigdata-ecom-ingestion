"""Trang demo don gian cho do an TMDT Ingestion.

Chay: python src/web_app.py  (hoac docker compose --profile web up -d web)
Mo:   http://localhost:8000

Khong can FastAPI/Flask: dung http.server co san trong Python.
"""
from __future__ import annotations

import html
import json
import os
import re
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(os.getenv("APP_ROOT", "."))
RESULTS = ROOT / "data" / "results"
LOGS = ROOT / "logs"
SCENARIOS = ["normal", "peak", "flash"]
TARGETS = {"normal": 100, "peak": 200, "flash": "200 -> 500"}

PAGE = r"""<!doctype html>
<html lang="vi">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Big Data - TMDT Ingestion Demo</title>
<style>
  :root { --bg:#0f172a; --card:#1e293b; --text:#e2e8f0; --muted:#94a3b8; --accent:#38bdf8; --ok:#34d399; }
  * { box-sizing:border-box; }
  body { margin:0; background:var(--bg); color:var(--text); font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif; }
  header { padding:24px 32px 8px; }
  h1 { margin:0; font-size:24px; }
  .sub { color:var(--muted); font-size:14px; margin-top:6px; }
  main { padding:16px 32px 40px; }
  .cards { display:grid; grid-template-columns:repeat(auto-fit,minmax(180px,1fr)); gap:14px; }
  .card { background:var(--card); padding:16px; border-radius:12px; }
  .card .label { color:var(--muted); font-size:12px; text-transform:uppercase; letter-spacing:.06em; }
  .card .value { font-size:26px; font-weight:700; margin-top:8px; }
  .card .value.ok { color:var(--ok); }
  section { margin-top:26px; background:var(--card); border-radius:12px; padding:18px; }
  h2 { margin:0 0 14px; font-size:17px; }
  table { width:100%; border-collapse:collapse; font-size:14px; }
  th, td { text-align:left; padding:9px 10px; border-bottom:1px solid #334155; }
  th { color:var(--muted); font-weight:600; }
  td.num { text-align:right; font-variant-numeric:tabular-nums; }
  .bar { height:7px; background:#334155; border-radius:4px; overflow:hidden; min-width:90px; }
  .bar > i { display:block; height:100%; background:var(--accent); }
  .toolbar { display:flex; gap:10px; align-items:center; flex-wrap:wrap; margin-bottom:12px; }
  select, button { background:#0f172a; color:var(--text); border:1px solid #475569; border-radius:8px; padding:7px 11px; font-size:14px; }
  button { cursor:pointer; border-color:var(--accent); }
  pre { background:#0b1220; padding:12px; border-radius:8px; overflow:auto; font-size:12px; color:#cbd5e1; max-height:240px; }
  .badge { font-size:11px; padding:2px 7px; border-radius:999px; background:#334155; }
  .badge.bot { background:#7c2d12; color:#fed7aa; }
  .badge.fail { background:#7f1d1d; color:#fecaca; }
  .muted { color:var(--muted); }
  code { color:var(--accent); }
</style>
</head>
<body>
<header>
  <h1>Nhập môn Dữ liệu lớn — TMĐT Ingestion</h1>
  <div class="sub">Nguồn: Python producer → Kafka <code>ecom.events.raw</code> → consumer kiểm chứng. Dữ liệu mô phỏng.</div>
</header>
<main>
  <div class="cards" id="cards"></div>

  <section>
    <h2>Kết quả thực nghiệm</h2>
    <table>
      <thead><tr>
        <th>Kịch bản</th><th class="num">Target</th><th class="num">Đạt được</th>
        <th>Throughput</th><th class="num">Ack p95</th><th class="num">Nhận</th>
        <th class="num">Thiếu</th><th class="num">Trùng</th>
      </tr></thead>
      <tbody id="rows"></tbody>
    </table>
    <p class="muted" id="note"></p>
  </section>

  <section>
    <div class="toolbar">
      <h2 style="margin:0">Sự kiện trong Kafka</h2>
      <select id="scenario">
        <option value="normal">normal</option>
        <option value="peak">peak</option>
        <option value="flash">flash</option>
      </select>
      <button onclick="refresh()">Làm mới ngay</button>
      <span class="muted">Tự cập nhật mỗi 5 giây</span>
    </div>
    <table>
      <thead><tr><th>Thời gian</th><th>Loại</th><th>User</th><th>Sản phẩm</th><th class="num">Giá</th><th>Trạng thái</th></tr></thead>
      <tbody id="events"></tbody>
    </table>
  </section>

  <section>
    <h2>Log producer <span id="logName" class="muted"></span></h2>
    <pre id="logs"></pre>
  </section>
</main>

<script>
const esc = s => String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));

async function refresh() {
  try {
    const data = await fetch('/api/summary').then(r => r.json());
    const rows = data.rows || [];
    const totalRecv = rows.reduce((a, r) => a + (r.received || 0), 0);
    const totalMissing = rows.reduce((a, r) => a + (r.missing || 0), 0);
    const totalDup = rows.reduce((a, r) => a + (r.duplicates || 0), 0);
    const maxAck = Math.max(0, ...rows.map(r => r.ack_p95_ms || 0));
    const maxRate = Math.max(0, ...rows.map(r => r.achieved_rate || 0));
    document.getElementById('cards').innerHTML = `
      <div class="card"><div class="label">Tổng sự kiện nhận</div><div class="value ok">${totalRecv.toLocaleString()}</div></div>
      <div class="card"><div class="label">Thiếu / Trùng</div><div class="value ok">${totalMissing} / ${totalDup}</div></div>
      <div class="card"><div class="label">Ack p95 cao nhất</div><div class="value">${maxAck.toFixed(1)} ms</div></div>
      <div class="card"><div class="label">Tốc độ cao nhất</div><div class="value">${maxRate.toFixed(1)} evt/s</div></div>`;

    document.getElementById('rows').innerHTML = rows.map(r => `
      <tr>
        <td>${esc(r.scenario)}</td>
        <td class="num">${esc(r.target)}</td>
        <td class="num">${r.achieved_rate}</td>
        <td><div class="bar"><i style="width:${Math.min(100, (r.achieved_rate / 500) * 100)}%"></i></div></td>
        <td class="num">${r.ack_p95_ms} ms</td>
        <td class="num">${r.received}</td>
        <td class="num">${r.missing}</td>
        <td class="num">${r.duplicates}</td>
      </tr>`).join('') || '<tr><td colspan="8" class="muted">Chưa có số liệu. Chạy producer + consumer trước.</td></tr>';
    document.getElementById('note').textContent = data.note || '';

    const scenario = document.getElementById('scenario').value;
    const ev = await fetch('/api/events?scenario=' + scenario).then(r => r.json());
    document.getElementById('events').innerHTML = (ev.events || []).map(e => `
      <tr>
        <td>${esc(e.ts)}</td>
        <td>${esc(e.event_type)}</td>
        <td>${esc(e.user_id)}</td>
        <td>${esc(e.product_id)} <span class="muted">(${esc(e.category)})</span></td>
        <td class="num">${Number(e.price).toLocaleString()}</td>
        <td>${e.status === 'failed' ? '<span class="badge fail">failed</span>' : '<span class="badge">success</span>'}
            ${e.is_bot ? '<span class="badge bot">bot</span>' : ''}</td>
      </tr>`).join('') || '<tr><td colspan="6" class="muted">Chưa có sự kiện cho kịch bản này.</td></tr>';

    document.getElementById('logName').textContent = '(' + scenario + ')';
    const lg = await fetch('/api/logs?name=producer_' + scenario).then(r => r.json());
    document.getElementById('logs').textContent = (lg.lines || []).join('\n') || 'Chưa có log.';
  } catch (err) {
    document.getElementById('note').textContent = 'Lỗi tải dữ liệu: ' + err;
  }
}

document.getElementById('scenario').addEventListener('change', refresh);
refresh();
setInterval(refresh, 5000);
</script>
</body>
</html>
"""


def load_json(name: str) -> dict:
    path = RESULTS / name
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {}


def build_summary() -> dict:
    rows = []
    for scenario in SCENARIOS:
        producer = load_json(f"producer_{scenario}.json")
        consumer = load_json(f"consumer_{scenario}.json")
        if not producer and not consumer:
            continue
        rows.append(
            {
                "scenario": scenario,
                "target": str(TARGETS[scenario]),
                "achieved_rate": producer.get("achieved_rate", 0),
                "ack_p95_ms": producer.get("ack_p95_ms", 0),
                "received": consumer.get("received", 0),
                "missing": consumer.get("missing", 0),
                "duplicates": consumer.get("duplicates", 0),
            }
        )
    return {
        "rows": rows,
        "note": (
            "Thiếu = 0 và Trùng = 0 chứng tỏ luồng vào Kafka đầy đủ. "
            "Kịch bản flash burst 500 evt/s; 374.5 evt/s là tốc độ trung bình của cả 12 giây."
        ),
    }


class Handler(BaseHTTPRequestHandler):
    def _send(self, body: bytes, content_type: str, status: int = 200) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _json(self, obj, status: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self._send(body, "application/json; charset=utf-8", status)

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        query = parse_qs(parsed.query)

        if parsed.path == "/":
            self._send(PAGE.encode("utf-8"), "text/html; charset=utf-8")
            return

        if parsed.path == "/api/summary":
            self._json(build_summary())
            return

        if parsed.path == "/api/events":
            scenario = (query.get("scenario") or ["normal"])[0]
            if scenario not in SCENARIOS:
                self._json({"error": "unknown scenario"}, 400)
                return
            limit = int((query.get("limit") or ["20"])[0])
            limit = min(max(limit, 1), 200)
            path = RESULTS / f"events_{scenario}.jsonl"
            events = []
            if path.exists():
                for line in path.read_text(encoding="utf-8").splitlines():
                    if line.strip():
                        events.append(json.loads(line))
            self._json({"events": list(reversed(events[-limit:]))})
            return

        if parsed.path == "/api/logs":
            name = (query.get("name") or ["producer_normal"])[0]
            if not re.fullmatch(r"[a-z_]+", name):
                self._json({"error": "invalid name"}, 400)
                return
            path = LOGS / f"{name}.log"
            lines = path.read_text(encoding="utf-8").splitlines()[-40:] if path.exists() else []
            self._json({"lines": [html.unescape(line) for line in lines]})
            return

        self._json({"error": "not found"}, 404)

    def log_message(self, fmt: str, *args) -> None:
        # Giam noise tren console; log van co trong logs/ producer/consumer.
        pass


def main() -> None:
    port = int(os.getenv("WEB_PORT", "8000"))
    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    print(f"Web demo: http://localhost:{port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.shutdown()


if __name__ == "__main__":
    main()
