"""
FMP Dashboard v0 - read-only web dashboard for the FMP v0.1 (CANDIDATE) server database.

It only READS fmp.db (the file written by fmp_server.py). It never talks to the ESP32 and never
changes the server, so the server and the dashboard run as two separate programs:

    window 1:  python fmp_server.py serve --port 5100
    window 2:  python fmp_dashboard.py            -> open http://127.0.0.1:8080

Shows: current level + status, communication OK/STALE, level history with the WARN/CRITICAL lines,
ALERT list, link health counters (duplicates, sequence gaps, rejected frames) and the raw message
and server-log tables. "Download CSV" exports the stored messages for the test sheet.

Important about time: an FMP frame carries NO timestamp. Every time on this page is the moment the
SERVER received the frame. A message the device held back and re-sent later therefore appears late
(it is drawn as a hollow dot and left out of the line).

Only the Python standard library is used.
"""
import argparse
import csv
import io
import json
import os
import sqlite3
import sys
import time
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

try:                                              # one definition of "stale", shared with the server
    from fmp_server import STALE_AFTER_S, communication_state
except ImportError:                               # dashboard copied somewhere without fmp_server.py
    STALE_AFTER_S = 180

    def communication_state(last_seen, now=None, stale_after=STALE_AFTER_S):
        now = time.time() if now is None else now
        if last_seen is None:
            return "NEVER"
        return "OK" if now - last_seen <= stale_after else "STALE"

RANGES = {"15m": 900, "1h": 3600, "6h": 21600, "24h": 86400, "7d": 604800, "all": None}
MAX_POINTS = 5000            # readings sent to the chart (newest kept)
MAX_MESSAGES = 100000        # rows read per request
KNOWN_EVENTS = ("DUP_IDENTICAL", "SEQ_GAP", "SEQ_OUT_OF_ORDER", "CONFLICT")


# =====================================================================
#  Data layer (read-only)
# =====================================================================
def open_db(path):
    if not os.path.isfile(path):                  # never let sqlite create an empty fmp.db by accident
        raise FileNotFoundError(path)
    db = sqlite3.connect(path, timeout=5)
    db.execute("PRAGMA query_only = ON")
    return db


def split_payload(payload):
    """'DATA,40,NORMAL' -> ('DATA', 40, 'NORMAL');  'HB,OK' -> ('HB', None, 'OK')."""
    parts = payload.split(",")
    mtype = parts[0]
    if mtype in ("DATA", "ALERT") and len(parts) == 3 and parts[1].isdigit():
        return mtype, int(parts[1]), parts[2]
    return mtype, None, ",".join(parts[1:])


def range_start(range_key, now):
    span = RANGES.get(range_key, RANGES["1h"])
    return 0.0 if span is None else now - span


def build_state(db, device, range_key, cfg):
    now = time.time()
    if range_key not in RANGES:
        range_key = "1h"
    since = range_start(range_key, now)
    devices = [r[0] for r in db.execute("SELECT device FROM devices ORDER BY device")]
    if device not in devices:
        device = devices[0] if devices else None
    out = {"ok": True, "now": now, "db": cfg["db_abs"], "devices": devices, "device": device,
           "range": range_key, "cfg": {"warn": cfg["warn"], "critical": cfg["critical"],
                                       "stale_after": STALE_AFTER_S}}
    if device is None:
        out.update(comm="NEVER", last_seen=None, current=None, fault=None, readings=[], gaps=[], faults=[],
                   alerts=[], alert_counts={}, type_counts={}, event_counts={}, messages=[], events=[],
                   truncated=False, start=now - (RANGES.get(range_key) or 3600), peak=None)
        return out

    seen = db.execute("SELECT last_seen, last_seq FROM devices WHERE device=?", (device,)).fetchone()
    last_seen = seen[0] if seen else None
    out["last_seen"] = last_seen
    out["last_seq"] = seen[1] if seen else None
    out["comm"] = communication_state(last_seen, now)

    # ---- current reading: newest DATA/ALERT by sequence among the last 20 that ARRIVED ------------
    # (not devices.last_level: a held, older message that arrives late would overwrite that column)
    cand = db.execute("SELECT seq, payload, received_at FROM messages WHERE device=? "
                      "AND type IN ('DATA','ALERT') ORDER BY received_at DESC, rowid DESC LIMIT 20",
                      (device,)).fetchall()
    current = None
    if cand:
        seq, payload, t = max(cand, key=lambda r: r[0])
        mtype, level, status = split_payload(payload)
        current = {"t": t, "age": now - t, "seq": seq, "type": mtype, "level": level, "status": status}
    out["current"] = current
    err = db.execute("SELECT received_at, payload FROM messages WHERE device=? AND type='ERROR' "
                     "ORDER BY received_at DESC, rowid DESC LIMIT 1", (device,)).fetchone()
    out["fault"] = None
    if err and (current is None or err[0] > current["t"]):
        out["fault"] = {"t": err[0], "age": now - err[0], "code": err[1].split(",", 1)[-1]}

    # ---- messages in range -------------------------------------------------------------------------
    rows = db.execute("SELECT seq, type, payload, received_at FROM messages WHERE device=? "
                      "AND received_at>=? ORDER BY received_at DESC, rowid DESC LIMIT ?",
                      (device, since, MAX_MESSAGES)).fetchall()
    rows.reverse()                                                    # oldest first = arrival order
    prior = db.execute("SELECT MAX(seq), MAX(received_at) FROM messages WHERE device=? AND received_at<?",
                       (device, since)).fetchone()
    run_max = prior[0] if prior and prior[0] is not None else -1
    prev_t = prior[1] if prior and prior[1] is not None else None

    readings, alerts, type_counts, alert_counts, times, faults = [], [], {}, {}, [], []
    for seq, mtype, payload, t in rows:
        type_counts[mtype] = type_counts.get(mtype, 0) + 1
        times.append(t)
        late = 1 if (seq < run_max and run_max - seq < 50000) else 0   # older seq arriving after a newer one
        run_max = max(run_max, seq)
        if mtype == "ERROR":
            faults.append([t, payload.split(",", 1)[-1]])
        if mtype in ("DATA", "ALERT"):
            _, level, status = split_payload(payload)
            if level is None:
                continue
            readings.append([t, level, status, mtype, seq, late])
            if mtype == "ALERT":
                alerts.append({"t": t, "seq": seq, "level": level, "status": status, "late": late})
                alert_counts[status] = alert_counts.get(status, 0) + 1
    truncated = len(rows) >= MAX_MESSAGES or len(readings) > MAX_POINTS
    if len(readings) > MAX_POINTS:
        readings = readings[-MAX_POINTS:]

    # ---- silence gaps: any valid frame counts (a repeat also refreshes last_seen on the server) ----
    for (t,) in db.execute("SELECT ts FROM log WHERE device=? AND event IN ('DUP_IDENTICAL','CONFLICT') "
                           "AND ts>=?", (device, since)):
        times.append(t)
    times.sort()
    gaps = []
    p = prev_t
    for t in times:
        if p is not None and t - p > STALE_AFTER_S:
            gaps.append([max(p, since), t])
        p = t
    if p is not None and now - p > STALE_AFTER_S:
        gaps.append([max(p, since), now])
    gaps = gaps[-200:]

    start = since
    if range_key == "all":
        start = readings[0][0] if readings else now - 3600
        if now - start < 60:
            start = now - 60
    if truncated and readings:                    # only the newest readings are sent: do not draw an empty past
        start = max(start, readings[0][0])
    out["start"] = start
    out["readings"] = readings
    out["gaps"] = gaps
    out["faults"] = faults[-100:]
    out["alerts"] = list(reversed(alerts))[:30]
    out["alert_counts"] = alert_counts
    out["type_counts"] = type_counts
    out["truncated"] = truncated
    peak = max(readings, key=lambda r: r[1]) if readings else None
    out["peak"] = {"t": peak[0], "level": peak[1], "status": peak[2]} if peak else None
    out["messages"] = [[t, seq, mtype, payload] for seq, mtype, payload, t in reversed(rows[-25:])]

    # ---- server log (device events + rejects that have no device) ----------------------------------
    ev = {}
    for event, n in db.execute("SELECT event, COUNT(*) FROM log WHERE ts>=? AND (device=? OR device IS NULL) "
                               "GROUP BY event", (since, device)):
        ev[event] = n
    out["event_counts"] = ev
    out["events"] = [[ts, event, detail or "", dev or ""] for ts, event, detail, dev in db.execute(
        "SELECT ts, event, detail, device FROM log WHERE ts>=? AND (device=? OR device IS NULL) "
        "ORDER BY id DESC LIMIT 25", (since, device))]
    return out


def build_csv(db, device, range_key):
    now = time.time()
    since = range_start(range_key, now)
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\r\n")
    w.writerow(["device", "seq", "type", "payload", "received_at_local", "received_at_epoch"])
    for dev, seq, mtype, payload, t in db.execute(
            "SELECT device, seq, type, payload, received_at FROM messages WHERE device=? AND received_at>=? "
            "ORDER BY received_at, rowid", (device, since)):
        w.writerow([dev, "%05d" % seq, mtype, payload,
                    time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(t)), "%.3f" % t])
    return buf.getvalue()


# =====================================================================
#  HTTP layer
# =====================================================================
class Handler(BaseHTTPRequestHandler):
    server_version = "FMPDashboard/0"
    cfg = None

    def log_message(self, fmt, *args):             # keep the console quiet
        pass

    def _send(self, code, body, ctype, extra=None):
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _json(self, code, obj):
        self._send(code, json.dumps(obj, separators=(",", ":")), "application/json; charset=utf-8")

    def do_GET(self):
        url = urlparse(self.path)
        q = parse_qs(url.query)
        device = (q.get("device", [""])[0] or "").upper()[:10]
        range_key = q.get("range", ["1h"])[0]
        try:
            if url.path in ("/", "/index.html"):
                self._send(200, PAGE.replace("__CONFIG__", json.dumps(
                    {"warn": self.cfg["warn"], "critical": self.cfg["critical"],
                     "refresh_ms": int(self.cfg["refresh"] * 1000)})), "text/html; charset=utf-8")
            elif url.path == "/api/state":
                db = open_db(self.cfg["db"])
                try:
                    self._json(200, build_state(db, device, range_key, self.cfg))
                finally:
                    db.close()
            elif url.path == "/export.csv":
                db = open_db(self.cfg["db"])
                try:
                    if range_key not in RANGES:
                        range_key = "1h"
                    name = "fmp_%s_%s.csv" % (device or "all", time.strftime("%Y%m%d_%H%M%S"))
                    self._send(200, build_csv(db, device, range_key), "text/csv; charset=utf-8",
                               {"Content-Disposition": 'attachment; filename="%s"' % name})
                finally:
                    db.close()
            elif url.path == "/favicon.ico":
                self._send(204, b"", "image/x-icon")
            else:
                self._send(404, "not found", "text/plain; charset=utf-8")
        except FileNotFoundError:
            self._json(503, {"ok": False, "error": "db_missing", "db": self.cfg["db_abs"]})
        except sqlite3.Error as e:
            self._json(500, {"ok": False, "error": "db_error", "detail": str(e), "db": self.cfg["db_abs"]})
        except (BrokenPipeError, ConnectionError):
            pass


def main(argv=None):
    ap = argparse.ArgumentParser(description="FMP dashboard v0 (read-only view of fmp.db)")
    ap.add_argument("--db", default="fmp.db", help="database written by fmp_server.py (default: fmp.db in this folder)")
    ap.add_argument("--host", default="127.0.0.1",
                    help="127.0.0.1 = this computer only (default). 0.0.0.0 = whole network, NO password")
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--warn", type=int, default=50, help="WARN line on the graph, cm (sketch placeholder: 50)")
    ap.add_argument("--critical", type=int, default=65, help="CRITICAL line on the graph, cm (sketch placeholder: 65)")
    ap.add_argument("--refresh", type=float, default=5.0, help="page refresh interval, seconds")
    ap.add_argument("--open", action="store_true", help="open the browser automatically")
    args = ap.parse_args(argv)

    Handler.cfg = {"db": args.db, "db_abs": os.path.abspath(args.db), "warn": args.warn,
                   "critical": args.critical, "refresh": max(1.0, args.refresh)}
    try:
        httpd = ThreadingHTTPServer((args.host, args.port), Handler)
    except OSError as e:
        print("Cannot listen on %s:%d (%s). Try another port, e.g. --port 8081" % (args.host, args.port, e))
        return 1
    httpd.daemon_threads = True
    shown = "127.0.0.1" if args.host in ("0.0.0.0", "") else args.host
    url = "http://%s:%d" % (shown, args.port)
    print("FMP dashboard: %s | db=%s (%s) | Ctrl+C to stop"
          % (url, Handler.cfg["db_abs"], "found" if os.path.isfile(args.db) else "NOT FOUND yet"), flush=True)
    if not os.path.isfile(args.db):
        print("  WARNING: that database file does not exist. Start fmp_server.py in this same folder,", flush=True)
        print("  or point to the right file with --db <path>.", flush=True)
    if args.host == "0.0.0.0":
        print("  NOTE: 0.0.0.0 lets every device on the network open this page. There is no password.", flush=True)
    if args.open:
        webbrowser.open(url)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nstopped")
    finally:
        httpd.server_close()
    return 0


# =====================================================================
#  The page (one self-contained HTML document: no internet needed)
# =====================================================================
PAGE = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>FMP Flood Monitor</title>
<style>
:root {
  color-scheme: light;
  --page: #f9f9f7; --surface: #fcfcfb; --ink: #0b0b0b; --ink2: #52514e; --muted: #898781;
  --grid: #e1e0d9; --axis: #c3c2b7; --border: rgba(11,11,11,.10); --series: #2a78d6;
  --good: #0ca30c; --warning: #fab219; --serious: #ec835a; --critical: #d03b3b;
  --good-bg: rgba(12,163,12,.12); --warning-bg: rgba(250,178,25,.20); --serious-bg: rgba(236,131,90,.18);
  --critical-bg: rgba(208,59,59,.12); --none-bg: rgba(137,135,129,.16);
  --zone-warn: rgba(250,178,25,.12); --zone-crit: rgba(208,59,59,.10); --gapfill: rgba(137,135,129,.16);
  --hover: rgba(11,11,11,.05);
}
@media (prefers-color-scheme: dark) {
  :root:not([data-theme="light"]) {
    color-scheme: dark;
    --page: #0d0d0d; --surface: #1a1a19; --ink: #ffffff; --ink2: #c3c2b7; --muted: #898781;
    --grid: #2c2c2a; --axis: #383835; --border: rgba(255,255,255,.10); --series: #3987e5;
    --good-bg: rgba(12,163,12,.22); --warning-bg: rgba(250,178,25,.20); --serious-bg: rgba(236,131,90,.22);
    --critical-bg: rgba(208,59,59,.28); --none-bg: rgba(137,135,129,.22);
    --zone-warn: rgba(250,178,25,.10); --zone-crit: rgba(208,59,59,.16); --gapfill: rgba(137,135,129,.22);
    --hover: rgba(255,255,255,.06);
  }
}
:root[data-theme="dark"] {
  color-scheme: dark;
  --page: #0d0d0d; --surface: #1a1a19; --ink: #ffffff; --ink2: #c3c2b7; --muted: #898781;
  --grid: #2c2c2a; --axis: #383835; --border: rgba(255,255,255,.10); --series: #3987e5;
  --good-bg: rgba(12,163,12,.22); --warning-bg: rgba(250,178,25,.20); --serious-bg: rgba(236,131,90,.22);
  --critical-bg: rgba(208,59,59,.28); --none-bg: rgba(137,135,129,.22);
  --zone-warn: rgba(250,178,25,.10); --zone-crit: rgba(208,59,59,.16); --gapfill: rgba(137,135,129,.22);
  --hover: rgba(255,255,255,.06);
}
* { box-sizing: border-box; }
html, body { margin: 0; }
body { background: var(--page); color: var(--ink); font: 14px/1.45 system-ui, -apple-system, "Segoe UI", sans-serif; }
.wrap { max-width: 1180px; margin: 0 auto; padding: 16px; }
header.top { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; margin-bottom: 12px; }
header.top h1 { font-size: 18px; font-weight: 600; margin: 0; flex: 1 1 auto; }
.upd { color: var(--ink2); font-size: 12px; }
button { font: inherit; color: var(--ink); }
.btn { background: var(--surface); border: 1px solid var(--border); border-radius: 8px; padding: 6px 12px; cursor: pointer; }
.btn:hover { background: var(--hover); }
:focus-visible { outline: 2px solid var(--series); outline-offset: 2px; }
.filters { display: flex; flex-wrap: wrap; gap: 12px 20px; align-items: center; margin-bottom: 16px; }
.filters label { color: var(--ink2); font-size: 12px; margin-right: 6px; }
select { font: inherit; color: var(--ink); background: var(--surface); border: 1px solid var(--border); border-radius: 8px; padding: 6px 8px; }
.seg { display: inline-flex; border: 1px solid var(--border); border-radius: 8px; overflow: hidden; background: var(--surface); }
.seg button { background: none; border: 0; padding: 6px 12px; cursor: pointer; border-right: 1px solid var(--border); white-space: nowrap; }
@media (max-width: 480px) { .seg button { padding: 6px 9px; } }
.seg button:last-child { border-right: 0; }
.seg button:hover { background: var(--hover); }
.seg button[aria-pressed="true"] { background: var(--series); color: #fff; font-weight: 600; }
a.btn { text-decoration: none; display: inline-block; color: var(--ink); }
.banner { border: 1px solid var(--critical); background: var(--critical-bg); border-radius: 8px; padding: 10px 12px; margin-bottom: 12px; }
.banner.warn { border-color: var(--serious); background: var(--serious-bg); }
.hidden { display: none !important; }
.card { background: var(--surface); border: 1px solid var(--border); border-radius: 12px; padding: 16px; min-width: 0; }
.card h2 { font-size: 13px; font-weight: 600; margin: 0 0 4px; color: var(--ink2); letter-spacing: .01em; }
.sub { color: var(--ink2); font-size: 12px; }
.tiles { display: grid; gap: 12px; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr)); margin-bottom: 12px; }
.tile.hero { grid-column: span 2; }
@media (max-width: 640px) { .tile.hero { grid-column: span 1; } }
.hero-fig { display: flex; align-items: baseline; gap: 8px; margin: 6px 0 8px; flex-wrap: wrap; }
.hero-fig .num { font-size: 64px; line-height: 1; font-weight: 600; }
.hero-fig .unit { font-size: 20px; color: var(--ink2); }
.val { font-size: 28px; font-weight: 600; line-height: 1.2; margin: 6px 0 4px; }
.chip { display: inline-flex; align-items: center; gap: 6px; padding: 3px 10px 3px 7px; border-radius: 999px; font-weight: 600; font-size: 13px; white-space: nowrap; }
.chip svg { width: 16px; height: 16px; flex: none; fill: none; stroke: currentColor; stroke-width: 1.75; stroke-linecap: round; stroke-linejoin: round; }
.chip span { color: var(--ink); }
.s-good { background: var(--good-bg); color: var(--good); }
.s-warn { background: var(--warning-bg); color: var(--warning); }
.s-serious { background: var(--serious-bg); color: var(--serious); }
.s-crit { background: var(--critical-bg); color: var(--critical); }
.s-none { background: var(--none-bg); color: var(--muted); }
.grid2 { display: grid; gap: 12px; grid-template-columns: 1fr; margin-top: 12px; }
@media (min-width: 900px) { .grid2 { grid-template-columns: 1fr 1fr; } }
.chart-head { display: flex; flex-wrap: wrap; gap: 8px 16px; align-items: flex-start; justify-content: space-between; margin-bottom: 8px; }
.key { display: flex; flex-wrap: wrap; gap: 4px 14px; color: var(--ink2); font-size: 12px; margin: 4px 0 8px; }
.key i { display: inline-block; vertical-align: -3px; margin-right: 5px; }
.chartwrap { position: relative; }
.chartwrap svg { display: block; width: 100%; touch-action: pan-y; }
.chartwrap svg text { font: 11px system-ui, -apple-system, "Segoe UI", sans-serif; fill: var(--ink2); }
.tip { position: absolute; pointer-events: none; background: var(--surface); border: 1px solid var(--border); border-radius: 8px; padding: 8px 10px; box-shadow: 0 4px 16px rgba(0,0,0,.16); font-size: 12px; min-width: 150px; z-index: 5; }
.tip .t1 { color: var(--ink2); }
.tip .t2 { font-size: 16px; font-weight: 600; margin: 2px 0; display: flex; align-items: center; gap: 8px; }
.tip .t2 b { display: inline-block; width: 14px; height: 0; border-top: 2px solid var(--series); }
.tip .t3 { color: var(--ink2); }
.empty { color: var(--ink2); padding: 28px 8px; text-align: center; }
table { width: 100%; border-collapse: collapse; font-size: 13px; }
th { text-align: left; font-weight: 600; color: var(--ink2); font-size: 12px; padding: 4px 8px 6px 0; border-bottom: 1px solid var(--grid); }
td { padding: 5px 8px 5px 0; border-bottom: 1px solid var(--grid); vertical-align: top; font-variant-numeric: tabular-nums; }
td.r, th.r { text-align: right; }
td:first-child { white-space: nowrap; }
td.det { max-width: 280px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: var(--ink2); }
td.mono, td .mono { font-family: ui-monospace, Consolas, "SF Mono", monospace; font-size: 12px; }
.tablewrap { overflow-x: auto; }
dl.health { margin: 8px 0 0; display: grid; grid-template-columns: auto 1fr; gap: 0 14px; }
dl.health dt { font-weight: 600; font-variant-numeric: tabular-nums; text-align: right; padding: 7px 0; border-bottom: 1px solid var(--grid); min-width: 3ch; }
dl.health dd { margin: 0; padding: 7px 0; border-bottom: 1px solid var(--grid); }
dl.health dd small { display: block; color: var(--ink2); font-size: 12px; }
dl.health dt.zero { color: var(--ink2); font-weight: 400; }
main.loading .card { opacity: .65; }
main .card { transition: opacity .15s; }
footer { color: var(--ink2); font-size: 12px; margin: 16px 0 4px; }
</style>
</head>
<body>
<div class="wrap">
  <header class="top">
    <h1>FMP Flood Monitor <span class="sub">&middot; v0 &middot; read-only view of the server database</span></h1>
    <span class="upd" id="upd"></span>
    <button class="btn" id="theme" type="button" aria-label="Change colour theme">Theme: auto</button>
  </header>

  <div id="banner" class="banner hidden" role="alert"></div>

  <div class="filters" role="group" aria-label="Filters">
    <span id="devbox" class="hidden"><label for="dev">Device</label><select id="dev"></select></span>
    <span><label id="rlabel">Time range</label>
      <span class="seg" id="ranges" role="group" aria-labelledby="rlabel"></span></span>
    <a class="btn hidden" id="csv" href="#">Download CSV</a>
  </div>

  <main id="main">
    <section class="tiles" aria-label="Summary">
      <div class="card tile hero"><h2>Current water level</h2><div id="t-level"></div></div>
      <div class="card tile"><h2>Communication</h2><div id="t-comm"></div></div>
      <div class="card tile"><h2>Alerts in range</h2><div id="t-alerts"></div></div>
      <div class="card tile"><h2>Peak level in range</h2><div id="t-peak"></div></div>
    </section>

    <section class="card" aria-label="Level history">
      <div class="chart-head">
        <div>
          <h2>Water level history</h2>
          <div class="sub">Level in cm, drawn at the time the server received each frame.</div>
        </div>
        <span class="seg" id="views" role="group" aria-label="Chart or table">
          <button type="button" data-v="chart" aria-pressed="true">Graph</button>
          <button type="button" data-v="table" aria-pressed="false">Table</button>
        </span>
      </div>
      <div class="key" id="key"></div>
      <div class="chartwrap" id="chartwrap">
        <div id="chart"></div>
        <div class="tip hidden" id="tip"></div>
      </div>
      <div id="table" class="tablewrap hidden"></div>
      <div class="sub" id="trunc"></div>
    </section>

    <div class="grid2">
      <section class="card" aria-label="Alerts"><h2>Alerts</h2><div class="sub">ALERT frames in the selected range, newest first (max 30).</div><div id="alerts"></div></section>
      <section class="card" aria-label="Link health"><h2>Link health</h2><div class="sub">Counts in the selected range, from the server log.</div><dl class="health" id="health"></dl></section>
    </div>
    <div class="grid2">
      <section class="card" aria-label="Messages"><h2>Latest stored messages</h2><div class="sub">Newest 25 frames the server accepted (any time range).</div><div id="msgs" class="tablewrap"></div></section>
      <section class="card" aria-label="Server log"><h2>Server log</h2><div class="sub">Newest 25 events in the selected range. Rejected frames have no device.</div><div id="events" class="tablewrap"></div></section>
    </div>
  </main>

  <footer id="foot"></footer>
</div>

<script>
(function () {
'use strict';
var CFG = __CONFIG__;
var NS = 'http://www.w3.org/2000/svg';
var RANGES = [['15m', '15 min'], ['1h', '1 h'], ['6h', '6 h'], ['24h', '24 h'], ['7d', '7 d'], ['all', 'All']];
var st = { device: '', range: '1h', view: 'chart', data: null, hover: -1, seq: 0, ok: true };

function $(id) { return document.getElementById(id); }
function H(tag, cls, text, parent) {
  var e = document.createElement(tag);
  if (cls) e.className = cls;
  if (text !== undefined && text !== null) e.textContent = text;
  if (parent) parent.appendChild(e);
  return e;
}
function S(tag, attrs, parent) {
  var e = document.createElementNS(NS, tag);
  for (var k in attrs) e.setAttribute(k, attrs[k]);
  if (parent) parent.appendChild(e);
  return e;
}
function clear(e) { while (e.firstChild) e.removeChild(e.firstChild); return e; }
function pad2(n) { return (n < 10 ? '0' : '') + n; }
function pad5(n) { var s = String(n); while (s.length < 5) s = '0' + s; return s; }
function hms(t) { var d = new Date(t * 1000); return pad2(d.getHours()) + ':' + pad2(d.getMinutes()) + ':' + pad2(d.getSeconds()); }
function hm(t) { var d = new Date(t * 1000); return pad2(d.getHours()) + ':' + pad2(d.getMinutes()); }
function md(t) { var d = new Date(t * 1000); return pad2(d.getMonth() + 1) + '-' + pad2(d.getDate()); }
function full(t) { return md(t) + ' ' + hms(t); }
function age(s) {
  if (s === null || s === undefined) return '-';
  s = Math.max(0, Math.round(s));
  if (s < 60) return s + ' s';
  var m = Math.floor(s / 60);
  if (m < 60) return m + ' min';
  var h = Math.floor(m / 60);
  if (h < 48) return h + ' h ' + pad2(m % 60) + ' min';
  return Math.floor(h / 24) + ' d';
}
function store(k, v) { try { if (v === undefined) return localStorage.getItem(k); localStorage.setItem(k, v); } catch (e) {} return null; }

/* ---------- status chips (always icon + label, never colour alone) ---------- */
var META = {
  NORMAL:   { label: 'NORMAL',       cls: 's-good',    icon: 'check' },
  OK:       { label: 'OK',           cls: 's-good',    icon: 'check' },
  WARN:     { label: 'WARNING',      cls: 's-warn',    icon: 'tri' },
  CRITICAL: { label: 'CRITICAL',     cls: 's-crit',    icon: 'diamond' },
  STALE:    { label: 'STALE',        cls: 's-serious', icon: 'clock' },
  NEVER:    { label: 'NO DATA YET',  cls: 's-none',    icon: 'dash' },
  FAULT:    { label: 'SENSOR FAULT', cls: 's-crit',    icon: 'x' }
};
var ICONS = {
  check: ['<circle cx="8" cy="8" r="6.5"/>', '<path d="M5 8.2l2.2 2.2L11 6"/>'],
  tri: ['<path d="M8 2l6.5 11.5h-13z"/>', '<path d="M8 6.5v3.2M8 11.6v.1"/>'],
  diamond: ['<path d="M8 1.5l6.5 6.5L8 14.5 1.5 8z"/>', '<path d="M8 5v3.8M8 11v.1"/>'],
  clock: ['<circle cx="8" cy="8" r="6.5"/>', '<path d="M8 4.5V8l2.4 1.5"/>'],
  dash: ['<circle cx="8" cy="8" r="6.5"/>', '<path d="M5 8h6"/>'],
  x: ['<circle cx="8" cy="8" r="6.5"/>', '<path d="M5.7 5.7l4.6 4.6M10.3 5.7l-4.6 4.6"/>']
};
function chip(key, parent) {
  var m = META[key] || { label: String(key), cls: 's-none', icon: 'dash' };
  var c = H('span', 'chip ' + m.cls, null, parent);
  var svg = S('svg', { viewBox: '0 0 16 16', 'aria-hidden': 'true' }, c);
  svg.innerHTML = ICONS[m.icon].join('');           // fixed internal strings only, never data
  H('span', null, m.label, c);
  return c;
}

/* ---------- tiles ---------- */
function renderTiles(d) {
  var box = clear($('t-level'));
  var cur = d.current;
  if (!cur) {
    H('div', 'empty', 'No reading stored yet.', box);
  } else {
    var fig = H('div', 'hero-fig', null, box);
    H('span', 'num', String(cur.level), fig);
    H('span', 'unit', 'cm', fig);
    chip(cur.status, fig);
    H('div', 'sub', 'Reading received ' + age(cur.age) + ' ago · ' + cur.type + ' seq ' + pad5(cur.seq), box);
    if (d.fault) {
      var f = H('div', null, null, box);
      f.style.marginTop = '8px';
      chip('FAULT', f);
      H('div', 'sub', d.fault.code + ' reported ' + age(d.fault.age) + ' ago, after this reading. The level above may be out of date.', box);
    }
  }
  box = clear($('t-comm'));
  var c = H('div', 'val', null, box);
  chip(d.comm, c);
  if (d.last_seen) H('div', 'sub', 'Last valid frame ' + age(d.now - d.last_seen) + ' ago', box);
  H('div', 'sub', 'STALE = no valid frame for ' + d.cfg.stale_after + ' s. It does not prove the hardware failed.', box);

  box = clear($('t-alerts'));
  var ac = d.alert_counts || {}, total = 0, k;
  for (k in ac) total += ac[k];
  H('div', 'val', String(total), box);
  H('div', 'sub', (ac.CRITICAL || 0) + ' critical · ' + (ac.WARN || 0) + ' warning', box);

  box = clear($('t-peak'));
  if (d.peak) {
    var v = H('div', 'val', d.peak.level + ' cm', box);
    H('div', 'sub', 'at ' + full(d.peak.t) + ' · ' + (META[d.peak.status] ? META[d.peak.status].label : d.peak.status), box);
  } else {
    H('div', 'val', '-', box);
    H('div', 'sub', 'No readings in this range.', box);
  }
  var title = (cur ? cur.level + ' cm ' + (META[cur.status] ? META[cur.status].label : '') + ' · ' : '') + 'FMP Flood Monitor';
  document.title = title;
}

/* ---------- chart ---------- */
function niceTop(max) {
  var raw = max / 5, p = Math.pow(10, Math.floor(Math.log(raw) / Math.LN10)), f = raw / p;
  var nf = f <= 1 ? 1 : f <= 2 ? 2 : f <= 5 ? 5 : 10, step = nf * p;
  return { step: step, top: Math.ceil(max / step - 1e-9) * step };
}
var XSTEPS = [1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400, 172800, 432000];
function xTicks(a, b, plotW) {
  var span = b - a, many = span > 86400 * 1.2;
  var n = Math.max(2, Math.floor(plotW / (many ? 90 : 70))), step = XSTEPS[XSTEPS.length - 1], i;
  for (i = 0; i < XSTEPS.length; i++) { if (span / XSTEPS[i] <= n) { step = XSTEPS[i]; break; } }
  var off = -new Date(a * 1000).getTimezoneOffset() * 60;
  var t = Math.ceil((a - off) / step) * step + off, out = [];
  while (t <= b + 1e-6) {
    var label = step < 60 ? hms(t) : step < 86400 ? (many ? md(t) + ' ' + hm(t) : hm(t)) : md(t);
    out.push([t, label]);
    t += step;
  }
  return out;
}
function shapePath(status, x, y) {
  if (status === 'CRITICAL') return 'M' + x + ',' + (y - 7) + 'L' + (x + 7) + ',' + y + 'L' + x + ',' + (y + 7) + 'L' + (x - 7) + ',' + y + 'Z';
  return 'M' + x + ',' + (y - 6.5) + 'L' + (x + 6.5) + ',' + (y + 5) + 'L' + (x - 6.5) + ',' + (y + 5) + 'Z';
}
function css(name) { return getComputedStyle(document.documentElement).getPropertyValue(name).trim(); }

var geo = null;
function renderKey(d) {
  var k = clear($('key'));
  function item(svgInner, text) {
    var s = H('span', null, null, k);
    var i = S('svg', { width: 16, height: 14, viewBox: '0 0 16 14', 'class': 'ki', 'aria-hidden': 'true' }, s);
    i.style.cssText = 'display:inline-block;vertical-align:-2px;margin-right:5px';
    i.innerHTML = svgInner;
    s.appendChild(document.createTextNode(text));
  }
  var hasW = false, hasC = false, hasLate = false, i;
  for (i = 0; i < d.readings.length; i++) {
    var r = d.readings[i];
    if (r[3] === 'ALERT' && r[2] === 'CRITICAL') hasC = true;
    else if (r[3] === 'ALERT') hasW = true;
    if (r[5]) hasLate = true;
  }
  item('<line x1="1" y1="7" x2="15" y2="7" stroke="var(--series)" stroke-width="2" stroke-linecap="round"/>', 'level');
  if (hasW) item('<path d="M8 1.5L14 11.5H2z" fill="var(--warning)" stroke="var(--surface)" stroke-width="1"/>', 'ALERT warning');
  if (hasC) item('<path d="M8 0.5L14.5 7 8 13.5 1.5 7z" fill="var(--critical)" stroke="var(--surface)" stroke-width="1"/>', 'ALERT critical');
  if (hasLate) item('<circle cx="8" cy="7" r="4" fill="var(--surface)" stroke="var(--series)" stroke-width="2"/>', 'late arrival');
  if (d.faults && d.faults.length) item('<path d="M4 3l8 8M12 3l-8 8" stroke="var(--critical)" stroke-width="2" stroke-linecap="round"/>', 'sensor fault (ERROR frame)');
  if (d.gaps.length) item('<rect x="1" y="1" width="14" height="12" fill="var(--gapfill)"/>', 'no frame for >' + d.cfg.stale_after + ' s');
}

function renderChart() {
  var d = st.data, host = clear($('chart'));
  geo = null;
  if (!d) return;
  var rd = d.readings;
  if (!rd.length) {
    H('div', 'empty', d.device ? 'No readings in this range yet. Start the ESP32 (or fmp_sim.py device) and wait for a frame.' : 'The database has no device yet.', host);
    return;
  }
  var W = Math.max(280, $('chartwrap').clientWidth), Ht = W < 520 ? 260 : 320;
  var M = { l: 40, r: 14, t: 22, b: 28 };
  var x0 = d.start, x1 = d.now;
  if (x1 - x0 < 1) x1 = x0 + 1;
  var maxL = 0, i;
  for (i = 0; i < rd.length; i++) if (rd[i][1] > maxL) maxL = rd[i][1];
  var nt = niceTop(Math.max(10, d.cfg.critical * 1.2, maxL * 1.1)), ymax = nt.top;
  var pw = W - M.l - M.r, ph = Ht - M.t - M.b;
  function sx(t) { return M.l + (t - x0) / (x1 - x0) * pw; }
  function sy(v) { return M.t + (1 - v / ymax) * ph; }

  var svg = S('svg', { width: W, height: Ht, viewBox: '0 0 ' + W + ' ' + Ht, role: 'img', tabindex: '0',
    'aria-label': 'Water level history, ' + rd.length + ' readings, latest ' + rd[rd.length - 1][1] + ' centimetres. Use the left and right arrow keys to read values, or switch to the table view.' }, host);

  // zones above the thresholds (a wash, labelled below)
  if (d.cfg.warn < ymax) S('rect', { x: M.l, y: M.t, width: pw, height: sy(d.cfg.warn) - M.t, fill: 'var(--zone-warn)' }, svg);
  if (d.cfg.critical < ymax) S('rect', { x: M.l, y: M.t, width: pw, height: sy(d.cfg.critical) - M.t, fill: 'var(--zone-crit)' }, svg);
  // y grid + labels
  for (var v = 0; v <= ymax + 1e-9; v += nt.step) {
    S('line', { x1: M.l, x2: W - M.r, y1: sy(v), y2: sy(v), stroke: v === 0 ? 'var(--axis)' : 'var(--grid)', 'stroke-width': 1 }, svg);
    var yl = S('text', { x: M.l - 6, y: sy(v) + 4, 'text-anchor': 'end' }, svg);
    yl.textContent = String(Math.round(v * 100) / 100);
  }
  var yu = S('text', { x: M.l - 6, y: 10, 'text-anchor': 'end' }, svg);
  yu.textContent = 'cm';
  // x ticks
  var xt = xTicks(x0, x1, pw);
  for (i = 0; i < xt.length; i++) {
    var tx = sx(xt[i][0]);
    S('line', { x1: tx, x2: tx, y1: Ht - M.b, y2: Ht - M.b + 4, stroke: 'var(--axis)' }, svg);
    var xl = S('text', { x: tx, y: Ht - 8, 'text-anchor': i === 0 && tx < M.l + 20 ? 'start' : (tx > W - M.r - 24 ? 'end' : 'middle') }, svg);
    xl.textContent = xt[i][1];
  }
  // silence bands
  for (i = 0; i < d.gaps.length; i++) {
    var ga = Math.max(d.gaps[i][0], x0), gb = Math.min(d.gaps[i][1], x1);
    if (gb <= ga) continue;
    var gw = Math.max(1, sx(gb) - sx(ga));
    S('rect', { x: sx(ga), y: M.t, width: gw, height: ph, fill: 'var(--gapfill)' }, svg);
    if (gw > 84) { var gt = S('text', { x: sx(ga) + gw / 2, y: M.t + ph - 6, 'text-anchor': 'middle' }, svg); gt.textContent = 'no frames'; }
  }
  // threshold lines with labels (text stays in ink colours)
  function threshold(val, label) {
    if (val >= ymax) return;
    S('line', { x1: M.l, x2: W - M.r, y1: sy(val), y2: sy(val), stroke: 'var(--ink2)', 'stroke-width': 1, 'stroke-dasharray': '5 4' }, svg);
    var t = S('text', { x: M.l + 6, y: sy(val) - 5 }, svg);
    t.textContent = label + ' ≥ ' + val + ' cm';
    t.setAttribute('style', 'paint-order:stroke;stroke:var(--surface);stroke-width:3px');
  }
  threshold(d.cfg.warn, 'WARNING');
  threshold(d.cfg.critical, 'CRITICAL');

  // the line: only readings that arrived in order; it is cut wherever a silence band lies between two points
  function crossesGap(a, b) {
    for (var g = 0; g < d.gaps.length; g++) if (d.gaps[g][0] < b && d.gaps[g][1] > a) return true;
    return false;
  }
  var pts = [], dpath = '', segLen = 0, prevOn = null, lonely = [];
  for (i = 0; i < rd.length; i++) {
    var p = { t: rd[i][0], v: rd[i][1], s: rd[i][2], k: rd[i][3], q: rd[i][4], late: rd[i][5], x: sx(rd[i][0]), y: sy(rd[i][1]) };
    pts.push(p);
    if (p.late) continue;
    if (prevOn && !crossesGap(prevOn.t, p.t)) {
      dpath += 'L' + p.x.toFixed(1) + ',' + p.y.toFixed(1); segLen++;
    } else {
      if (prevOn && segLen === 1) lonely.push(prevOn);
      dpath += 'M' + p.x.toFixed(1) + ',' + p.y.toFixed(1); segLen = 1;
    }
    prevOn = p;
  }
  if (prevOn && segLen === 1) lonely.push(prevOn);
  if (dpath) S('path', { d: dpath, fill: 'none', stroke: 'var(--series)', 'stroke-width': 2, 'stroke-linejoin': 'round', 'stroke-linecap': 'round' }, svg);
  for (i = 0; i < lonely.length; i++) {            // a reading with no neighbour: a line would draw nothing
    S('circle', { cx: lonely[i].x, cy: lonely[i].y, r: 5.5, fill: 'var(--surface)' }, svg);
    S('circle', { cx: lonely[i].x, cy: lonely[i].y, r: 4, fill: 'var(--series)' }, svg);
  }
  // ERROR frames (sensor fault) sit on the baseline
  for (i = 0; i < (d.faults || []).length; i++) {
    var fx = sx(d.faults[i][0]);
    if (fx < M.l || fx > W - M.r) continue;
    var fy = M.t + ph - 12;
    var fm = S('path', { d: 'M' + (fx - 4.5) + ',' + (fy - 4.5) + 'l9,9M' + (fx + 4.5) + ',' + (fy - 4.5) + 'l-9,9', stroke: 'var(--critical)', 'stroke-width': 2.5, 'stroke-linecap': 'round', fill: 'none' }, svg);
    var ft = S('title', {}, fm);
    ft.textContent = d.faults[i][1] + ' at ' + full(d.faults[i][0]);
  }
  // markers
  var lastOn = null;
  for (i = 0; i < pts.length; i++) {
    var q = pts[i];
    if (!q.late) lastOn = q;
    if (q.k === 'ALERT') {
      var shape = S('path', { d: shapePath(q.s, q.x, q.y), fill: q.s === 'CRITICAL' ? 'var(--critical)' : 'var(--warning)', stroke: 'var(--surface)', 'stroke-width': 2, 'stroke-linejoin': 'round' }, svg);
      shape.setAttribute('style', 'paint-order:stroke');
    } else if (q.late) {
      S('circle', { cx: q.x, cy: q.y, r: 4.5, fill: 'var(--surface)', stroke: 'var(--series)', 'stroke-width': 2 }, svg);
    }
  }
  if (lastOn) {
    S('circle', { cx: lastOn.x, cy: lastOn.y, r: 6, fill: 'var(--surface)' }, svg);
    S('circle', { cx: lastOn.x, cy: lastOn.y, r: 4.5, fill: 'var(--series)' }, svg);
    var el = S('text', { x: lastOn.x > W - M.r - 36 ? lastOn.x - 10 : lastOn.x + 10, y: Math.max(M.t + 10, lastOn.y - 10), 'text-anchor': lastOn.x > W - M.r - 36 ? 'end' : 'start' }, svg);
    el.textContent = lastOn.v + ' cm';
    el.setAttribute('style', 'font-weight:600;fill:var(--ink);paint-order:stroke;stroke:var(--surface);stroke-width:3px');
  }
  // hover layer
  var cross = S('line', { y1: M.t, y2: Ht - M.b, stroke: 'var(--ink2)', 'stroke-width': 1, visibility: 'hidden' }, svg);
  var ring = S('circle', { r: 6, fill: 'var(--surface)', stroke: 'var(--series)', 'stroke-width': 2, visibility: 'hidden' }, svg);
  var hit = S('rect', { x: M.l, y: M.t, width: pw, height: ph, fill: 'transparent' }, svg);
  geo = { pts: pts, cross: cross, ring: ring, W: W, H: Ht, M: M };

  function nearest(clientX) {
    var r = svg.getBoundingClientRect(), x = (clientX - r.left) * (W / r.width), best = 0, bd = 1e18, j;
    for (j = 0; j < pts.length; j++) { var dd = Math.abs(pts[j].x - x); if (dd < bd) { bd = dd; best = j; } }
    return best;
  }
  hit.addEventListener('pointermove', function (e) { showTip(nearest(e.clientX)); });
  hit.addEventListener('pointerdown', function (e) { showTip(nearest(e.clientX)); });
  hit.addEventListener('pointerleave', function () { hideTip(); });
  svg.addEventListener('focus', function () { if (st.hover < 0) showTip(pts.length - 1); });
  svg.addEventListener('blur', function () { hideTip(); });
  svg.addEventListener('keydown', function (e) {
    var h = st.hover < 0 ? pts.length - 1 : st.hover;
    if (e.key === 'ArrowLeft') h = Math.max(0, h - 1);
    else if (e.key === 'ArrowRight') h = Math.min(pts.length - 1, h + 1);
    else if (e.key === 'Home') h = 0;
    else if (e.key === 'End') h = pts.length - 1;
    else if (e.key === 'Escape') { hideTip(); return; }
    else return;
    e.preventDefault();
    showTip(h);
  });
  if (st.hover >= 0 && st.hover < pts.length) showTip(st.hover); else hideTip();
}

function showTip(i) {
  if (!geo || i < 0 || i >= geo.pts.length) return;
  st.hover = i;
  var p = geo.pts[i], tip = clear($('tip'));
  geo.cross.setAttribute('x1', p.x); geo.cross.setAttribute('x2', p.x); geo.cross.setAttribute('visibility', 'visible');
  geo.ring.setAttribute('cx', p.x); geo.ring.setAttribute('cy', p.y); geo.ring.setAttribute('visibility', 'visible');
  H('div', 't1', full(p.t), tip);
  var row = H('div', 't2', null, tip);
  H('b', null, null, row);
  H('span', null, p.v + ' cm', row);
  H('div', 't3', (META[p.s] ? META[p.s].label : p.s) + ' · ' + p.k + ' seq ' + pad5(p.q), tip);
  if (p.late) H('div', 't3', 'Late arrival: an older sequence received after a newer one. Drawn at the time it arrived.', tip);
  tip.classList.remove('hidden');
  var wrap = $('chartwrap'), w = tip.offsetWidth, left = p.x + 14;
  if (left + w > wrap.clientWidth) left = p.x - w - 14;
  tip.style.left = Math.max(0, left) + 'px';
  tip.style.top = Math.max(0, Math.min(p.y - 20, geo.H - tip.offsetHeight - 30)) + 'px';
}
function hideTip() {
  st.hover = -1;
  $('tip').classList.add('hidden');
  if (geo) { geo.cross.setAttribute('visibility', 'hidden'); geo.ring.setAttribute('visibility', 'hidden'); }
}

/* ---------- table view of the chart ---------- */
function mkTable(parent, heads, rows, opts) {
  var t = H('table', null, null, parent), thd = H('thead', null, null, t), tr = H('tr', null, null, thd), i, j;
  for (i = 0; i < heads.length; i++) H('th', opts && opts.right && opts.right.indexOf(i) >= 0 ? 'r' : null, heads[i], tr);
  var tb = H('tbody', null, null, t);
  for (i = 0; i < rows.length; i++) {
    var r = H('tr', null, null, tb);
    for (j = 0; j < rows[i].length; j++) {
      var cell = rows[i][j], td = H('td', null, null, r);
      if (opts && opts.right && opts.right.indexOf(j) >= 0) td.className = 'r';
      if (opts && opts.det === j) { td.className = 'det'; td.title = cell; }
      if (opts && opts.mono && opts.mono.indexOf(j) >= 0) td.classList.add('mono');
      if (cell && cell.chip) chip(cell.chip, td); else td.textContent = cell;
    }
  }
  return t;
}
function renderTable() {
  var d = st.data, box = clear($('table'));
  if (!d || !d.readings.length) { H('div', 'empty', 'No readings in this range.', box); return; }
  var rows = [], i, rd = d.readings, n = 0;
  for (i = rd.length - 1; i >= 0 && n < 300; i--, n++) {
    rows.push([full(rd[i][0]), pad5(rd[i][4]), rd[i][3], String(rd[i][1]), { chip: rd[i][2] }, rd[i][5] ? 'late arrival' : '']);
  }
  mkTable(box, ['Received', 'Seq', 'Type', 'Level (cm)', 'Status', 'Note'], rows, { right: [3], mono: [1] });
  if (rd.length > 300) H('div', 'sub', 'Showing the newest 300 of ' + rd.length + ' readings. Use Download CSV for everything.', box);
}

/* ---------- lists ---------- */
function renderAlerts(d) {
  var box = clear($('alerts'));
  if (!d.alerts.length) { H('div', 'empty', 'No ALERT frames in this range.', box); return; }
  var rows = d.alerts.map(function (a) { return [full(a.t), pad5(a.seq), String(a.level), { chip: a.status }, a.late ? 'late arrival' : '']; });
  mkTable(box, ['Received', 'Seq', 'Level (cm)', 'Status', 'Note'], rows, { right: [2], mono: [1] });
}
var HEALTH = [
  ['DUP_IDENTICAL', 'Repeated frames', 'The device sent the same message again (no ACK arrived in time). Stored once and ACKed again.'],
  ['SEQ_GAP', 'Sequence gaps', 'A sequence number was skipped. The frame may still be waiting on the device, or it may be lost.'],
  ['SEQ_OUT_OF_ORDER', 'Out-of-order arrivals', 'An older sequence arrived after a newer one. Expected after an outage: ALERTs are sent before older DATA.'],
  ['CONFLICT', 'Conflicts', 'Same device and sequence but different content. Never ACKed.'],
  ['REJECT', 'Rejected frames', 'Bad CRC, bad format, unknown device or junk bytes. Never ACKed. See the server log.']
];
function renderHealth(d) {
  var dl = clear($('health')), ec = d.event_counts || {}, tc = d.type_counts || {}, k;
  var rej = 0, known = 0;
  for (k in ec) { if (k.indexOf('REJECT_') === 0) rej += ec[k]; else if (KNOWN(k)) known += ec[k]; }
  function KNOWN(e) { return e === 'DUP_IDENTICAL' || e === 'SEQ_GAP' || e === 'SEQ_OUT_OF_ORDER' || e === 'CONFLICT'; }
  function row(num, title, text) {
    var dt = H('dt', num === 0 ? 'zero' : null, String(num), dl), dd = H('dd', null, null, dl);
    H('span', null, title, dd);
    H('small', null, text, dd);
  }
  var tot = 0; for (k in tc) tot += tc[k];
  var parts = ['DATA', 'ALERT', 'HB', 'ERROR'].map(function (t) { return t + ' ' + (tc[t] || 0); }).join(' · ');
  row(tot, 'Frames stored', parts);
  HEALTH.forEach(function (h) { row(h[0] === 'REJECT' ? rej : (ec[h[0]] || 0), h[1], h[2]); });
  var other = 0; for (k in ec) { if (!KNOWN(k) && k.indexOf('REJECT_') !== 0) other += ec[k]; }
  if (other) row(other, 'Other log events', 'See the server log.');
}
function renderMsgs(d) {
  var box = clear($('msgs'));
  if (!d.messages.length) { H('div', 'empty', 'Nothing stored for this device yet.', box); return; }
  mkTable(box, ['Received', 'Seq', 'Payload'], d.messages.map(function (m) { return [full(m[0]), pad5(m[1]), m[3]]; }), { mono: [1, 2] });
}
function renderEvents(d) {
  var box = clear($('events'));
  if (!d.events.length) { H('div', 'empty', 'No server log events in this range.', box); return; }
  mkTable(box, ['Time', 'Event', 'Detail'], d.events.map(function (e) { return [full(e[0]), e[1], e[2]]; }), { det: 2, mono: [1] });
}

/* ---------- controls + loading ---------- */
function setBanner(kind, text) {
  var b = $('banner');
  if (!text) { b.classList.add('hidden'); return; }
  b.className = 'banner' + (kind === 'warn' ? ' warn' : '');
  b.textContent = text;
}
function renderAll() {
  var d = st.data;
  if (!d) return;
  var sel = $('dev');
  if (sel.options.length !== d.devices.length || (d.devices.length && sel.options[0].value !== d.devices[0])) {
    clear(sel);
    d.devices.forEach(function (x) { var o = H('option', null, x, sel); o.value = x; });
  }
  if (d.device) sel.value = d.device;
  $('devbox').classList.toggle('hidden', d.devices.length < 2);
  st.device = d.device || '';
  $('csv').href = '/export.csv?device=' + encodeURIComponent(st.device) + '&range=' + st.range;
  $('csv').classList.toggle('hidden', !d.device);
  renderTiles(d);
  renderKey(d);
  if (st.view === 'chart') renderChart(); else renderTable();
  $('trunc').textContent = d.truncated ? 'Very large range: only the newest ' + d.readings.length + ' readings are drawn. Download CSV for the full data.' : '';
  renderAlerts(d); renderHealth(d); renderMsgs(d); renderEvents(d);
  $('foot').textContent = 'Database: ' + d.db + '. Times are this computer’s local time and mean when the server received the frame. ' +
    'Threshold lines (WARNING ≥ ' + d.cfg.warn + ' cm, CRITICAL ≥ ' + d.cfg.critical + ' cm) are reference values set with --warn / --critical; ' +
    'the status shown comes from the status the device sent.';
}
function load(userAction) {
  var my = ++st.seq;
  if (userAction) $('main').classList.add('loading');
  var url = '/api/state?device=' + encodeURIComponent(st.device) + '&range=' + st.range;
  fetch(url, { cache: 'no-store' }).then(function (r) {
    return r.json().then(function (j) { return { status: r.status, body: j }; });
  }).then(function (res) {
    if (my !== st.seq) return;
    $('main').classList.remove('loading');
    if (res.status === 503 && res.body.error === 'db_missing') {
      setBanner('crit', 'Database file not found: ' + res.body.db + '. Start fmp_server.py in the same folder as this file, or run the dashboard with --db <path to fmp.db>.');
      return;
    }
    if (!res.body.ok) { setBanner('crit', 'Database error: ' + (res.body.detail || res.body.error)); return; }
    setBanner('', '');
    st.data = res.body;
    st.ok = true;
    $('upd').textContent = 'Updated ' + hms(res.body.now);
    renderAll();
  }).catch(function () {
    if (my !== st.seq) return;
    $('main').classList.remove('loading');
    st.ok = false;
    setBanner('warn', 'Cannot reach the dashboard program (it may have been stopped). This is not a device problem. ' + (st.data ? 'Showing the data from ' + hms(st.data.now) + '.' : ''));
  });
}
function buildRanges() {
  var box = clear($('ranges'));
  RANGES.forEach(function (r) {
    var b = H('button', null, r[1], box);
    b.type = 'button';
    b.setAttribute('aria-pressed', r[0] === st.range ? 'true' : 'false');
    b.addEventListener('click', function () {
      st.range = r[0]; store('fmp.range', r[0]);
      Array.prototype.forEach.call(box.children, function (c, i) { c.setAttribute('aria-pressed', RANGES[i][0] === st.range ? 'true' : 'false'); });
      load(true);
    });
  });
}
function applyTheme(mode) {
  var root = document.documentElement;
  if (mode === 'light' || mode === 'dark') root.setAttribute('data-theme', mode); else root.removeAttribute('data-theme');
  $('theme').textContent = 'Theme: ' + (mode === 'light' || mode === 'dark' ? mode : 'auto');
  $('theme').setAttribute('data-mode', mode);
}
function init() {
  var r = store('fmp.range');
  if (r && RANGES.some(function (x) { return x[0] === r; })) st.range = r;
  var th = store('fmp.theme') || 'auto';
  applyTheme(th);
  $('theme').addEventListener('click', function () {
    var cur = $('theme').getAttribute('data-mode'), nxt = cur === 'auto' ? 'light' : cur === 'light' ? 'dark' : 'auto';
    store('fmp.theme', nxt); applyTheme(nxt);
    if (st.data) renderAll();
  });
  buildRanges();
  $('dev').addEventListener('change', function () { st.device = $('dev').value; load(true); });
  Array.prototype.forEach.call($('views').children, function (b) {
    b.addEventListener('click', function () {
      st.view = b.getAttribute('data-v');
      Array.prototype.forEach.call($('views').children, function (c) { c.setAttribute('aria-pressed', c === b ? 'true' : 'false'); });
      $('chartwrap').classList.toggle('hidden', st.view !== 'chart');
      $('key').classList.toggle('hidden', st.view !== 'chart');
      $('table').classList.toggle('hidden', st.view !== 'table');
      if (st.data) { if (st.view === 'chart') renderChart(); else renderTable(); }
    });
  });
  var rt;
  window.addEventListener('resize', function () { clearTimeout(rt); rt = setTimeout(function () { if (st.data && st.view === 'chart') renderChart(); }, 120); });
  load(true);
  setInterval(function () { if (!document.hidden) load(false); }, CFG.refresh_ms);
  document.addEventListener('visibilitychange', function () { if (!document.hidden) load(false); });
}
init();
})();
</script>
</body>
</html>
"""


if __name__ == "__main__":
    sys.exit(main())
