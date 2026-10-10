"""
FMP v0.1 (CANDIDATE) device simulator + automated scenarios.

A Python stand-in for the ESP32 device. It follows the proposal:
  * stop-and-wait: DATA / ALERT / ERROR wait for a matching ACK (default 5 s), 3 attempts in total
    (1 first send + 2 retries); every retry reuses the same sequence number and the same payload
  * an ACK is accepted only if framing, CRC, device id and sequence match a pending message
  * sequence counter and unconfirmed messages are saved to a state file and survive a restart
  * ALERT has priority over ERROR over DATA; HB is sent after a silence and is never ACKed
  * a CRITICAL ALERT whose delivery stays unconfirmed triggers ONE SMS attempt (SMS here is a stub)
  * unconfirmed messages keep their sequence and payload and are sent again when the data path recovers

Commands:
  python fmp_sim.py selftest                 run every scenario against an in-process server, print a report
  python fmp_sim.py run lost_ack             run one scenario (see: python fmp_sim.py list)
  python fmp_sim.py device --host 127.0.0.1 --port 5100 --count 20 --interval 2
                                             a live fake device that talks to a running fmp_server.py

The numbers printed by "selftest" check that the CODE behaves as designed on one computer. They are not
performance results for the cellular link and must not be reported as such.

Only the Python standard library is used.
"""
import argparse
import asyncio
import heapq
import json
import math
import os
import random
import shutil
import sqlite3
import statistics
import sys
import tempfile
import time
from collections import Counter

import fmp_proto as P
from fmp_server import FmpServer, communication_state

HOST = "127.0.0.1"
DEV = "FM001"
# Test timing: much shorter than the proposal's 5 s so a scenario takes seconds, not minutes.
FAST = dict(ack_timeout=0.15, max_attempts=3, connect_timeout=0.5, hb_after=0)


# =====================================================================
#  SMS stub (the real SMS goes through the SIM900A, not through Python)
# =====================================================================
class SmsStub(object):
    def __init__(self, available=True):
        self.available = available
        self.sent = []                                   # (time, text, accepted_by_modem)

    def send(self, text):
        ok = self.available
        self.sent.append((time.monotonic(), text, ok))
        return ok


# =====================================================================
#  Device client
# =====================================================================
class DeviceClient(object):
    PRIO = {"ALERT": 0, "ERROR": 1, "DATA": 2, "HB": 3}

    def __init__(self, device, host, port, state_path, ack_timeout=5.0, max_attempts=3,
                 connect_timeout=5.0, hb_after=60.0, sms=None):
        self.device, self.host, self.port = device, host, port
        self.state_path = state_path
        self.ack_timeout, self.max_attempts = ack_timeout, max_attempts
        self.connect_timeout, self.hb_after = connect_timeout, hb_after
        self.sms = sms
        self.state = self._load_state()
        self.queue = []                    # heap of (priority, seq)
        self._queued = set()
        self.records = {}                  # seq -> statistics record
        self.unconfirmed = set()
        self.waiters = {}
        self.reader = self.writer = None
        self.busy = False
        self.send_order = []
        self.unmatched_acks = 0
        self.invalid_rx = 0
        self.last_tx = time.monotonic()
        self._tasks = []
        self._wake = None

    # ---------- persistence ----------
    def _load_state(self):
        if os.path.exists(self.state_path):
            with open(self.state_path) as f:
                return json.load(f)
        return {"next_seq": 1, "pending": {}}

    def _save_state(self):
        tmp = self.state_path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(self.state, f)
        os.replace(tmp, self.state_path)

    # ---------- records ----------
    def _new_record(self, seq, mtype, data, resumed=False):
        return dict(seq=seq, type=mtype, data=tuple(data), t_first=None, t_ack=None, t_declared=None,
                    attempts=0, timeouts=0, rounds=0, delivered=False, first_round_ok=None,
                    late_ack=False, sms=0, sms_ok=None, t_sms=None, resumed=resumed,
                    frame_len=len(P.build(self.device, mtype, seq, *data)))

    def _push(self, seq):
        if seq not in self._queued:
            self._queued.add(seq)
            heapq.heappush(self.queue, (self.PRIO[self.records[seq]["type"]], seq))
            if self._wake is not None:
                self._wake.set()

    # ---------- public API ----------
    async def start(self):
        self._wake = asyncio.Event()
        for key in sorted(self.state["pending"], key=int):            # resume after a restart
            p = self.state["pending"][key]
            seq = int(key)
            self.records[seq] = self._new_record(seq, p["type"], p["data"], resumed=True)
            self._push(seq)
        self._tasks.append(asyncio.ensure_future(self._worker()))
        if self.hb_after:
            self._tasks.append(asyncio.ensure_future(self._hb_loop()))

    def submit(self, mtype, *data):
        """Create a new logical message. The sequence number is assigned and saved before it is sent."""
        seq = self.state["next_seq"]
        self.state["next_seq"] = seq + 1
        data = tuple(str(x) for x in data)
        if mtype in P.TRACKED:
            self.state["pending"][str(seq)] = {"type": mtype, "data": list(data)}
        self._save_state()
        self.records[seq] = self._new_record(seq, mtype, data)
        self._push(seq)
        return seq

    async def drain(self, timeout=30.0, recovery_rounds=3):
        """Wait until the queue is empty. Unconfirmed messages get up to recovery_rounds more tries."""
        end = time.monotonic() + timeout
        rounds = 0
        while time.monotonic() < end:
            if not self.queue and not self.busy:
                if not self.unconfirmed or rounds >= recovery_rounds:
                    return
                rounds += 1
                self._requeue_unconfirmed()
            await asyncio.sleep(0.01)

    async def close(self):
        """Stop everything immediately. State is saved at every change, so this is also a 'crash'."""
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []
        self._drop_conn()

    # ---------- internals ----------
    async def _worker(self):
        while True:
            if not self.queue:
                self._wake.clear()
                await self._wake.wait()
                continue
            _, seq = heapq.heappop(self.queue)
            self._queued.discard(seq)
            rec = self.records[seq]
            self.busy = True
            try:
                if rec["type"] == "HB":
                    rec["attempts"], rec["t_first"] = 1, time.monotonic()
                    self.send_order.append(seq)
                    await self._send(rec)                       # best effort, no ACK, no retry
                elif await self._deliver(rec):
                    self._requeue_unconfirmed()                 # data path works: try the retained ones
            finally:
                self.busy = False

    async def _hb_loop(self):
        while True:
            await asyncio.sleep(self.hb_after / 4.0)
            if time.monotonic() - self.last_tx >= self.hb_after and not self.queue and not self.busy:
                self.submit("HB", "OK")

    def _requeue_unconfirmed(self):
        for seq in sorted(self.unconfirmed):
            self._push(seq)

    async def _deliver(self, rec):
        loop = asyncio.get_running_loop()
        seq = rec["seq"]
        rec["rounds"] += 1
        for _ in range(self.max_attempts):
            rec["attempts"] += 1
            if rec["t_first"] is None:
                rec["t_first"] = time.monotonic()
                self.send_order.append(seq)
            fut = loop.create_future()
            self.waiters[seq] = fut
            if await self._send(rec):
                try:
                    await asyncio.wait_for(fut, self.ack_timeout)
                    rec["delivered"] = True
                except asyncio.TimeoutError:
                    rec["timeouts"] += 1
            else:
                await asyncio.sleep(self.ack_timeout)           # connection failed: wait like a timeout
            self.waiters.pop(seq, None)
            if rec["delivered"]:
                break
        if rec["first_round_ok"] is None:
            rec["first_round_ok"] = rec["delivered"]
        if rec["delivered"]:
            self.unconfirmed.discard(seq)
            self.state["pending"].pop(str(seq), None)
            self._save_state()
            return True
        # attempts used up: delivery is UNCONFIRMED (the server may still have stored it)
        if rec["t_declared"] is None:
            rec["t_declared"] = time.monotonic()
        self.unconfirmed.add(seq)
        if (rec["type"] == "ALERT" and rec["data"][1] == "CRITICAL" and rec["sms"] == 0
                and self.sms is not None):                      # one SMS attempt per critical event
            rec["sms"] = 1
            rec["t_sms"] = time.monotonic()
            rec["sms_ok"] = self.sms.send(
                "FLOOD ALERT | Device %s | Seq %05d | Water %s cm | CRITICAL | Data delivery unconfirmed"
                % (self.device, seq, rec["data"][0]))
        return False

    async def _ensure_conn(self):
        if self.writer is not None and not self.writer.is_closing():
            return True
        try:
            reader, writer = await asyncio.wait_for(asyncio.open_connection(self.host, self.port),
                                                    self.connect_timeout)
        except (OSError, asyncio.TimeoutError):
            return False
        self.reader, self.writer = reader, writer
        self._tasks.append(asyncio.ensure_future(self._rx_loop(reader, writer)))
        return True

    def _drop_conn(self):
        if self.writer is not None:
            self.writer.close()
        self.reader = self.writer = None

    async def _send(self, rec):
        if not await self._ensure_conn():
            return False
        frame = P.build(self.device, rec["type"], rec["seq"], *rec["data"])
        try:
            self.writer.write(frame)
            await self.writer.drain()
        except (ConnectionError, OSError):
            self._drop_conn()
            return False
        self.last_tx = time.monotonic()
        return True

    async def _rx_loop(self, reader, writer):
        deframer = P.Deframer()
        try:
            while True:
                data = await reader.read(1024)
                if not data:
                    break
                for kind, chunk in deframer.feed(data):
                    if kind != "frame":
                        self.invalid_rx += 1
                        continue
                    try:
                        m = P.parse(chunk)
                    except P.FrameError:
                        self.invalid_rx += 1                    # bad framing / CRC: not an ACK
                        continue
                    if m.type == "ACK" and m.device == self.device:
                        self._on_ack(m.seq)
                    else:
                        self.invalid_rx += 1
        except (ConnectionError, OSError):
            pass
        finally:
            if self.writer is writer:
                self.reader = self.writer = None
            writer.close()

    def _on_ack(self, seq):
        now = time.monotonic()
        fut = self.waiters.get(seq)
        rec = self.records.get(seq)
        if fut is not None and not fut.done():
            rec["t_ack"] = now
            fut.set_result(True)
        elif seq in self.unconfirmed:                           # late ACK after the attempts were used up
            rec["t_ack"], rec["delivered"], rec["late_ack"] = now, True, True
            self.unconfirmed.discard(seq)
            self.state["pending"].pop(str(seq), None)
            self._save_state()
        else:
            self.unmatched_acks += 1                            # ACK for nothing that is pending


# =====================================================================
#  Test helpers
# =====================================================================
def level_status(level):
    """PLACEHOLDER thresholds for the simulator only. Real thresholds are agreed after calibration."""
    return "NORMAL" if level < 100 else ("WARN" if level < 150 else "CRITICAL")


def workload(n, rng):
    """n logical tracked messages: ~80 % DATA, ~15 % ALERT (WARN/CRITICAL), ~5 % ERROR."""
    out = []
    for _ in range(n):
        r = rng.random()
        if r < 0.80:
            lv = rng.randint(20, 200)
            out.append(("DATA", (str(lv), level_status(lv))))
        elif r < 0.95:
            out.append(("ALERT", (str(rng.randint(100, 200)), rng.choice(["WARN", "CRITICAL"]))))
        else:
            out.append(("ERROR", ("SENSOR_FAIL",)))
    return out


async def make_env(**server_kwargs):
    d = tempfile.mkdtemp(prefix="fmp_")
    srv = FmpServer(db_path=os.path.join(d, "fmp.db"), devices=(DEV,), port=0, **server_kwargs)
    await srv.start()
    return d, srv


def cleanup(d, srv):
    srv.close_db()
    shutil.rmtree(d, ignore_errors=True)


def db_query(srv, sql, args=()):
    con = sqlite3.connect(srv.db_path)
    try:
        return con.execute(sql, args).fetchall()
    finally:
        con.close()


def log_counts(srv):
    return dict(db_query(srv, "SELECT event, COUNT(*) FROM log GROUP BY event"))


def pct(a, b):
    return 100.0 * a / b if b else float("nan")


def percentile(sorted_vals, p):
    """Nearest-rank percentile."""
    if not sorted_vals:
        return float("nan")
    k = max(1, int(math.ceil(p / 100.0 * len(sorted_vals))))
    return sorted_vals[k - 1]


def client_metrics(clients, srv):
    """The metrics of the proposal's evaluation table, for the tracked messages the client(s) generated."""
    recs = {}
    for c in clients:                                           # a later client (after a restart) wins
        recs.update(c.records)
    tracked = [r for r in recs.values() if r["type"] in P.TRACKED]
    stored = dict(((seq, payload) for seq, payload in db_query(
        srv, "SELECT seq, payload FROM messages WHERE device=? AND type IN ('DATA','ALERT','ERROR')", (DEV,))))
    gen = len(tracked)
    accepted = sum(1 for r in tracked if r["seq"] in stored)
    mism = sum(1 for r in tracked if r["seq"] in stored
               and stored[r["seq"]] != ",".join((r["type"],) + r["data"]))
    confirmed = [r for r in tracked if r["delivered"]]
    lat = sorted((r["t_ack"] - r["t_first"]) * 1000.0 for r in confirmed if r["t_ack"] and r["t_first"])
    retried = sum(1 for r in tracked if r["attempts"] >= 2)
    by_type = {}
    for t in P.TRACKED:
        g = sum(1 for r in tracked if r["type"] == t)
        a = sum(1 for r in tracked if r["type"] == t and r["seq"] in stored)
        if g:
            by_type[t] = "%d/%d" % (a, g)
    sms = [r for r in tracked if r["sms"]]
    sms_delay = [(r["t_sms"] - r["t_declared"]) * 1000.0 for r in sms if r["t_declared"] and r["t_sms"]]
    logs = log_counts(srv)
    rows_total = db_query(srv, "SELECT COUNT(*) FROM messages")[0][0]
    rows_unique = db_query(srv, "SELECT COUNT(*) FROM (SELECT DISTINCT device, seq FROM messages)")[0][0]
    size_ok, size_json = [], []
    for r in tracked:
        size_ok.append(r["frame_len"])
        body = {"id": DEV, "type": r["type"], "seq": r["seq"]}
        if r["type"] in ("DATA", "ALERT"):
            body.update(level=int(r["data"][0]), status=r["data"][1])
        else:
            body.update(fault=r["data"][0])
        size_json.append(len(json.dumps(body, separators=(",", ":"))))
    return dict(
        generated=gen, accepted=accepted, delivery_pct=pct(accepted, gen), by_type=by_type,
        confirmed=len(confirmed), first_round_failed=sum(1 for r in tracked if r["first_round_ok"] is False),
        late_acks=sum(1 for r in tracked if r["late_ack"]),
        lat_median_ms=statistics.median(lat) if lat else float("nan"),
        lat_p95_ms=percentile(lat, 95), attempt_timeouts=sum(r["timeouts"] for r in tracked),
        retried=retried, retry_pct=pct(retried, gen), total_attempts=sum(r["attempts"] for r in tracked),
        dup_suppressed=logs.get("DUP_IDENTICAL", 0), dup_rows=rows_total - rows_unique,
        payload_mismatch=mism, conflicts=logs.get("CONFLICT", 0),
        unmatched_acks=sum(c.unmatched_acks for c in clients),
        sms_attempts=len(sms), sms_accepted=sum(1 for r in sms if r["sms_ok"]),
        sms_delay_ms=statistics.median(sms_delay) if sms_delay else float("nan"),
        frame_bytes_avg=statistics.mean(size_ok) if size_ok else float("nan"),
        json_bytes_avg=statistics.mean(size_json) if size_json else float("nan"),
        swallowed=srv.swallowed, log=logs)


async def raw_session(srv, chunks, pause=0.0, read_for=0.4):
    """Open a plain TCP connection, send chunks, return all parsed ACK frames that came back."""
    reader, writer = await asyncio.open_connection(HOST, srv.port)
    got = bytearray()

    async def rx():
        try:
            while True:
                d = await reader.read(4096)
                if not d:
                    return
                got.extend(d)
        except (ConnectionError, OSError):
            return

    task = asyncio.ensure_future(rx())
    for c in chunks:
        writer.write(c)
        await writer.drain()
        await asyncio.sleep(pause)
    await asyncio.sleep(read_for)
    writer.close()
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    acks = []
    for kind, chunk in P.Deframer().feed(bytes(got)):
        if kind == "frame":
            try:
                acks.append(P.parse(chunk))
            except P.FrameError:
                pass
    return acks


def result(name, desc, metrics, checks, extra=None):
    return dict(name=name, desc=desc, metrics=metrics, checks=checks, extra=extra or {})


# =====================================================================
#  Scenarios (each uses >= 100 logical messages, as proposed)
# =====================================================================
async def run_client_scenario(seed, server_kwargs, pace=0.005, sms=None, mid_hook=None, post_hook=None):
    d, srv = await make_env(seed=seed, **server_kwargs)
    cl = DeviceClient(DEV, HOST, srv.port, os.path.join(d, "state.json"), sms=sms, **FAST)
    await cl.start()
    items = workload(100, random.Random(seed))
    for i, (typ, data) in enumerate(items):
        cl.submit(typ, *data)
        if mid_hook:
            await mid_hook(i, srv)
        await asyncio.sleep(pace)
    if post_hook:
        await post_hook(srv)
    await cl.drain(60)
    return d, srv, cl


async def sc_normal():
    d, srv, cl = await run_client_scenario(1, {})
    m = client_metrics([cl], srv)
    checks = [("all 100 accepted by the server", m["accepted"] == 100),
              ("all 100 confirmed by a matching ACK", m["confirmed"] == 100),
              ("no retries needed", m["retried"] == 0),
              ("stored payload equals sent payload", m["payload_mismatch"] == 0),
              ("no duplicate rows", m["dup_rows"] == 0),
              ("no SMS without a failure", m["sms_attempts"] == 0)]
    await cl.close()
    await srv.stop()
    cleanup(d, srv)
    return result("normal", "100 messages, clean link", m, checks)


async def sc_lost_ack():
    sms = SmsStub(True)
    d, srv, cl = await run_client_scenario(2, dict(ack_drop=0.30), sms=sms)
    m = client_metrics([cl], srv)
    sms_recs = [r for r in cl.records.values() if r["sms"]]
    checks = [("server stored every message even when the ACK was lost", m["accepted"] == m["generated"] == 100),
              ("retries happened", m["retried"] > 0),
              ("every repeat was recognised, none stored twice",
               m["dup_rows"] == 0 and m["dup_suppressed"] == m["total_attempts"] - m["accepted"]),
              ("stored payload equals sent payload", m["payload_mismatch"] == 0),
              ("SMS only for CRITICAL ALERTs whose first round failed",
               all(r["type"] == "ALERT" and r["data"][1] == "CRITICAL" and r["first_round_ok"] is False
                   for r in sms_recs)),
              ("SMS at most once per event", all(r["sms"] == 1 for r in sms_recs))]
    await cl.close()
    await srv.stop()
    cleanup(d, srv)
    return result("lost_ack", "server drops 30 % of ACKs", m, checks)


async def sc_delayed_ack():
    d, srv, cl = await run_client_scenario(3, dict(ack_delay=(0.0, 0.30)))
    m = client_metrics([cl], srv)
    checks = [("all 100 accepted", m["accepted"] == 100),
              ("late ACKs caused retries", m["retried"] > 0),
              ("repeats suppressed, no duplicate rows", m["dup_rows"] == 0 and m["dup_suppressed"] > 0),
              ("extra / late ACKs for finished messages were ignored", m["unmatched_acks"] > 0),
              ("stored payload equals sent payload", m["payload_mismatch"] == 0)]
    await cl.close()
    await srv.stop()
    cleanup(d, srv)
    return result("delayed_ack", "ACKs delayed 0-300 ms (timeout is 150 ms)", m, checks)


async def _outage(sms_available):
    sms = SmsStub(sms_available)

    async def hook(i, srv):
        if i == 30:
            srv.down = True

    async def post(srv):
        await asyncio.sleep(1.5)                                # outage continues for a while
        srv.down = False

    d, srv, cl = await run_client_scenario(4, {}, pace=0.02, sms=sms, mid_hook=hook, post_hook=post)
    m = client_metrics([cl], srv)
    sms_recs = [r for r in cl.records.values() if r["sms"]]
    checks = [("outage really swallowed frames", m["swallowed"] > 0),
              ("fallback only for CRITICAL ALERTs after the attempts were used up",
               all(r["type"] == "ALERT" and r["data"][1] == "CRITICAL" and r["first_round_ok"] is False
                   for r in sms_recs) and len(sms_recs) > 0),
              ("one SMS per critical event", all(r["sms"] == 1 for r in sms_recs)),
              ("retained messages delivered after recovery (same seq, same payload)",
               m["accepted"] == 100 and m["payload_mismatch"] == 0),
              ("no duplicate rows", m["dup_rows"] == 0),
              ("delayed deliveries identifiable (first round failed, later accepted)", m["first_round_failed"] > 0)]
    if not sms_available:
        checks.append(("SMS submission failure is recorded, not hidden", m["sms_attempts"] > 0 and m["sms_accepted"] == 0))
    await cl.close()
    await srv.stop()
    cleanup(d, srv)
    return result("outage_sms_ok" if sms_available else "outage_sms_fail",
                  "data service down for ~3 s, SMS %s" % ("working" if sms_available else "NOT working"), m, checks)


async def sc_outage_sms_ok():
    return await _outage(True)


async def sc_outage_sms_fail():
    return await _outage(False)


async def sc_priority():
    d, srv = await make_env(seed=5, ack_delay=(0.1, 0.1))
    cl = DeviceClient(DEV, HOST, srv.port, os.path.join(d, "state.json"),
                      ack_timeout=0.5, max_attempts=3, connect_timeout=0.5, hb_after=0)
    await cl.start()
    for i in range(30):
        cl.submit("DATA", 50 + i, "NORMAL")
    alert_seq = cl.submit("ALERT", 190, "CRITICAL")
    await cl.drain(30)
    pos = cl.send_order.index(alert_seq)
    m = client_metrics([cl], srv)
    checks = [("CRITICAL ALERT jumped the queue of 30 routine readings (sent within the first 3)", pos <= 2),
              ("all 31 accepted", m["accepted"] == 31)]
    await cl.close()
    await srv.stop()
    cleanup(d, srv)
    return result("priority", "ALERT submitted behind 30 queued DATA", m, checks, {"alert_send_position": pos + 1})


async def sc_heartbeat():
    d, srv = await make_env(seed=6)
    cl = DeviceClient(DEV, HOST, srv.port, os.path.join(d, "state.json"),
                      ack_timeout=0.15, max_attempts=3, connect_timeout=0.5, hb_after=0.4)
    await cl.start()
    cl.submit("DATA", 80, "NORMAL")
    await asyncio.sleep(1.6)                                    # silence: heartbeats should appear
    hb_rows = db_query(srv, "SELECT COUNT(*) FROM messages WHERE type='HB'")[0][0]
    seen = db_query(srv, "SELECT last_seen FROM devices WHERE device=?", (DEV,))[0][0]
    state_now = communication_state(seen, time.time())
    state_later = communication_state(seen, time.time() + 181)
    m = client_metrics([cl], srv)
    checks = [("heartbeats were sent during the silence", hb_rows >= 2),
              ("HB took sequence numbers (DATA was seq 1, HB used later numbers)", hb_rows >= 2 and cl.state["next_seq"] >= 4),
              ("HB was never ACKed", cl.unmatched_acks == 0 and m["confirmed"] == 1),
              ("last-seen refreshed -> communication OK", state_now == "OK"),
              ("181 s of silence -> STALE", state_later == "STALE")]
    await cl.close()
    await srv.stop()
    cleanup(d, srv)
    return result("heartbeat", "idle device sends HB, server tracks last seen", m, checks, {"hb_rows": hb_rows})


async def sc_malformed():
    d, srv = await make_env(seed=7)

    def fc(covered, crc=None):                                  # frame with a CRC computed on 'covered'
        # Built by hand on purpose: P.frame_from_covered() refuses invalid input
        # (bad CRC text, spaces, over-long frames), and these test frames must be invalid.
        body = covered.encode("ascii")
        if crc is None:
            crc = "%04X" % P.crc16(body)
        return P.START + body + b"," + crc.encode("ascii") + P.END

    kinds = [  # (name, builder(seq) -> bytes, expected server log event)
        ("data_one_field", lambda s: fc("FM001,DATA,%05d,50" % s), "REJECT_FIELD_COUNT"),
        ("data_extra_field", lambda s: fc("FM001,DATA,%05d,50,NORMAL,EXTRA" % s), "REJECT_FIELD_COUNT"),
        ("hb_extra_field", lambda s: fc("FM001,HB,%05d,OK,OK" % s), "REJECT_FIELD_COUNT"),
        ("unknown_type", lambda s: fc("FM001,PING,%05d,OK" % s), "REJECT_BAD_TYPE"),
        ("seq_4_digits", lambda s: fc("FM001,DATA,%04d,50,NORMAL" % (s % 10000)), "REJECT_BAD_SEQ"),
        ("seq_letter", lambda s: fc("FM001,DATA,5A%03d,50,NORMAL" % (s % 1000)), "REJECT_BAD_SEQ"),
        ("unknown_device", lambda s: fc("FM999,DATA,%05d,50,NORMAL" % s), "REJECT_UNKNOWN_DEVICE"),
        ("device_lowercase", lambda s: fc("fm001,DATA,%05d,50,NORMAL" % s), "REJECT_BAD_DEVICE"),
        ("level_negative", lambda s: fc("FM001,DATA,%05d,-5,NORMAL" % s), "REJECT_BAD_VALUE"),
        ("level_letters", lambda s: fc("FM001,DATA,%05d,ABC,NORMAL" % s), "REJECT_BAD_VALUE"),
        ("bad_status", lambda s: fc("FM001,DATA,%05d,50,FLOODING" % s), "REJECT_BAD_VALUE"),
        ("alert_with_NORMAL", lambda s: fc("FM001,ALERT,%05d,50,NORMAL" % s), "REJECT_BAD_VALUE"),
        ("unknown_fault", lambda s: fc("FM001,ERROR,%05d,BROKEN" % s), "REJECT_BAD_VALUE"),
        ("hb_not_OK", lambda s: fc("FM001,HB,%05d,NOPE" % s), "REJECT_BAD_VALUE"),
        ("empty_fields", lambda s: fc("FM001,DATA,%05d,," % s), "REJECT_BAD_VALUE"),
        ("device_sends_ACK", lambda s: fc("FM001,ACK,%05d,OK" % s), "REJECT_DIRECTION"),
        ("crc_lowercase", lambda s: fc("FM001,HB,%05d,OK" % s, "ab12"), "REJECT_BAD_CRC_FORMAT"),
        # Over 128 bytes: the stream deframer drops it as junk before parse() sees it.
        ("too_long", lambda s: fc("FM001,DATA,%05d,%s,NORMAL" % (s, "9" * 120)), "REJECT_JUNK"),
        ("non_ascii", lambda s: b"*FM,FM001,HB,%05d,\xffK,ABCD#" % s, "REJECT_NON_ASCII"),
        ("space_inside", lambda s: fc("FM001,DATA,%05d,5 0,NORMAL" % s), "REJECT_FORMAT"),
        ("missing_end", lambda s: b"*FM,FM001,DATA,%05d,50,NORMAL,1234" % s, "REJECT_JUNK"),
        ("no_markers", lambda s: b"GET / HTTP/1.1\r\nHost: x\r\n\r\n", "REJECT_JUNK"),
    ]
    injected = []
    for i in range(100):
        name, build_fn, expect = kinds[i % len(kinds)]
        injected.append((name, build_fn(50000 + i), expect))
    chunks = []
    for _, frame, _ in injected:
        chunks.append(frame)
    probes = [P.build(DEV, "DATA", 1, "60", "NORMAL"), P.build(DEV, "ALERT", 2, "170", "CRITICAL"),
              P.build(DEV, "ERROR", 3, "SENSOR_FAIL"), P.build(DEV, "HB", 4, "OK"), P.build(DEV, "DATA", 5, "61", "NORMAL")]
    acks = await raw_session(srv, chunks + probes, pause=0.002, read_for=0.6)
    logs = log_counts(srv)
    expected = Counter(e for _, _, e in injected if e != "REJECT_JUNK")
    exact = all(logs.get(ev, 0) == n for ev, n in expected.items())
    junk_expected_bytes = sum(len(fr) for _, fr, e in injected if e == "REJECT_JUNK")
    rejected_total = sum(n for ev, n in logs.items() if ev.startswith("REJECT_"))
    rows = db_query(srv, "SELECT seq FROM messages ORDER BY seq")
    ack_seqs = sorted(a.seq for a in acks)
    checks = [("100 invalid frames injected", len(injected) == 100),
              ("every invalid frame rejected with the expected reason", exact),
              ("garbage and unterminated frames discarded and logged as junk (all %d bytes accounted for)" % junk_expected_bytes,
               logs.get("REJECT_JUNK", 0) >= 1 and srv.junk_bytes == junk_expected_bytes),
              ("none of them was stored", all(r[0] < 50000 for r in rows)),
              ("none of them got an ACK (only the 4 valid tracked probes did)", ack_seqs == [1, 2, 3, 5]),
              ("server stayed in sync: the 5 valid probes were stored", len(rows) == 5)]
    m = dict(injected=len(injected), rejected_logged=rejected_total, reasons=dict(
        (k, v) for k, v in sorted(logs.items()) if k.startswith("REJECT_")))
    await srv.stop()
    cleanup(d, srv)
    return result("malformed", "100 malformed / invalid frames (valid CRC where possible)", m, checks)


async def sc_crc_corrupt():
    d, srv = await make_env(seed=8)
    rng = random.Random(8)
    frames = []
    for i, (typ, data) in enumerate(workload(100, rng)):
        good = P.build(DEV, typ, 100 + i, *data)
        body = bytearray(good)
        lo, hi = len(P.START), len(good) - 1 - 4 - 1            # covered bytes only (before ",CRC#")
        while True:
            pos = rng.randrange(lo, hi)
            ch = chr(body[pos])
            if ch.isdigit():
                new = rng.choice([c for c in "0123456789" if c != ch])
            elif ch.isupper():
                new = rng.choice([c for c in "ABCDEFGHIJKLMNOPQRSTUVWXYZ" if c != ch])
            else:
                continue                                        # never touch commas
            body[pos] = ord(new)
            break
        frames.append(bytes(body))
    acks = await raw_session(srv, frames, pause=0.002, read_for=0.5)
    logs = log_counts(srv)
    rows = db_query(srv, "SELECT COUNT(*) FROM messages")[0][0]
    checks = [("100 frames with one modified CRC-covered byte injected", len(frames) == 100),
              ("all 100 rejected for CRC failure", logs.get("REJECT_BAD_CRC", 0) == 100),
              ("none stored", rows == 0), ("none ACKed", len(acks) == 0)]
    m = dict(injected=len(frames), crc_rejected=logs.get("REJECT_BAD_CRC", 0), stored=rows, acks=len(acks))
    await srv.stop()
    cleanup(d, srv)
    return result("crc_corrupt", "100 frames, one covered byte changed", m, checks)


async def sc_duplicates():
    d, srv, cl = await run_client_scenario(9, {})
    for _ in range(10):
        cl.submit("HB", "OK")                                   # HB are repeated too
    await cl.drain(10)
    rng = random.Random(9)
    stored = db_query(srv, "SELECT seq, type, payload FROM messages ORDER BY seq")
    frames, tracked_repeats, hb_repeats = [], 0, 0
    for seq, typ, payload in stored:
        fr = P.build(DEV, typ, seq, *payload.split(",")[1:])
        for _ in range(rng.randint(1, 2)):
            frames.append(fr)
            if typ in P.TRACKED:
                tracked_repeats += 1
            else:
                hb_repeats += 1
    conflicts = []
    for seq, typ, payload in [x for x in stored if x[1] in ("DATA", "ALERT")][:20]:
        conflicts.append(P.build(DEV, typ, seq, "999", "WARN" if typ == "ALERT" else "NORMAL"))
    rows_before = db_query(srv, "SELECT COUNT(*) FROM messages")[0][0]
    log_before = log_counts(srv)
    acks_dup = await raw_session(srv, frames, pause=0.001, read_for=0.6)
    acks_conf = await raw_session(srv, conflicts, pause=0.001, read_for=0.4)
    log_after = log_counts(srv)
    rows_after = db_query(srv, "SELECT COUNT(*) FROM messages")[0][0]
    same_payloads = db_query(srv, "SELECT seq, payload FROM messages ORDER BY seq") == [(s, p) for s, _, p in stored]
    dup_logged = log_after.get("DUP_IDENTICAL", 0) - log_before.get("DUP_IDENTICAL", 0)
    checks = [("%d injected repeats (tracked %d, HB %d)" % (len(frames), tracked_repeats, hb_repeats), len(frames) > 100),
              ("every injected repeat recognised as a duplicate", dup_logged == len(frames)),
              ("no extra rows were created", rows_after == rows_before),
              ("every repeat of a tracked message was ACKed again (%d ACKs), HB repeats were not" % len(acks_dup),
               len(acks_dup) == tracked_repeats),
              ("%d same-key / different-content frames logged as CONFLICT" % len(conflicts),
               log_after.get("CONFLICT", 0) == len(conflicts)),
              ("conflicts got no success ACK", len(acks_conf) == 0),
              ("original stored content unchanged", same_payloads)]
    m = dict(unique_stored=rows_before, injected_repeats=len(frames), suppressed=dup_logged,
             re_acks=len(acks_dup), conflicts_injected=len(conflicts), conflicts_logged=log_after.get("CONFLICT", 0),
             extra_rows=rows_after - rows_before)
    await cl.close()
    await srv.stop()
    cleanup(d, srv)
    return result("duplicates", "100 messages + 10 HB replayed 1-2 times, plus 20 reuses of a key with different content", m, checks)


async def sc_restart():
    d, srv = await make_env(seed=10, ack_drop=0.2)
    state = os.path.join(d, "state.json")
    items = workload(100, random.Random(10))
    a = DeviceClient(DEV, HOST, srv.port, state, **FAST)
    await a.start()
    for i in range(46):
        a.submit(*((items[i][0],) + items[i][1]))
        await asyncio.sleep(0.004)
    await a.close()                                             # "power cut" in the middle of the run
    pending_at_crash = len(a.state["pending"])
    b = DeviceClient(DEV, HOST, srv.port, state, **FAST)         # restart: reads the state file
    next_seq_after_restart = b.state["next_seq"]
    await b.start()
    for i in range(46, 100):
        b.submit(*((items[i][0],) + items[i][1]))
        await asyncio.sleep(0.004)
    await b.drain(60)
    m = client_metrics([a, b], srv)
    seqs = [r[0] for r in db_query(srv, "SELECT seq FROM messages ORDER BY seq")]
    checks = [("counter survived the restart (no number reused)",
              next_seq_after_restart == 47 and len(seqs) == len(set(seqs))),
              ("unconfirmed messages were saved and sent again (%d were pending at the crash)" % pending_at_crash,
               pending_at_crash > 0),
              ("all 100 messages with seq 1..100 are on the server", seqs == list(range(1, 101))),
              ("stored payload equals sent payload", m["payload_mismatch"] == 0),
              ("no duplicate rows", m["dup_rows"] == 0)]
    await b.close()
    await srv.stop()
    cleanup(d, srv)
    return result("restart", "device restarts after message 46 (state file), 20 % ACK loss", m, checks,
                  {"pending_at_crash": pending_at_crash})


async def sc_fragmentation():
    d, srv = await make_env(seed=11)
    rng = random.Random(11)
    frames = [P.build(DEV, typ, i + 1, *data) for i, (typ, data) in enumerate(workload(100, rng))]
    stream = b"".join(frames)
    chunks, i = [], 0
    while i < len(stream):                                      # random pieces of 1..9 bytes (split frames)
        n = rng.randint(1, 9)
        chunks.append(stream[i:i + n])
        i += n
    acks = await raw_session(srv, chunks, pause=0.0005, read_for=0.8)
    d_rows = db_query(srv, "SELECT COUNT(*) FROM messages")[0][0]
    logs = log_counts(srv)
    # second run: 10 frames glued together in one write (several frames per read)
    frames2 = [P.build(DEV, "DATA", 1000 + i, "70", "NORMAL") for i in range(100)]
    glued = [b"".join(frames2[k:k + 10]) for k in range(0, 100, 10)]
    acks2 = await raw_session(srv, glued, pause=0.002, read_for=0.6)
    rows2 = db_query(srv, "SELECT COUNT(*) FROM messages")[0][0]
    checks = [("100 frames cut into 1-9 byte pieces: all stored", d_rows == 100),
              ("... and all 100 ACKs came back", len(acks) == 100),
              ("no frame was rejected", sum(n for ev, n in logs.items() if ev.startswith("REJECT_")) == 0),
              ("100 frames glued 10 per write: all stored", rows2 - d_rows == 100),
              ("... and all 100 ACKs came back", len(acks2) == 100)]
    m = dict(pieces=len(chunks), stored_split=d_rows, acks_split=len(acks), stored_glued=rows2 - d_rows, acks_glued=len(acks2))
    await srv.stop()
    cleanup(d, srv)
    return result("fragmentation", "frames split into tiny pieces / several frames per read", m, checks)


async def sc_deframer_unit():
    f1, f2 = P.build(DEV, "DATA", 1, "50", "NORMAL"), P.build(DEV, "HB", 2, "OK")
    byte_by_byte = []
    df = P.Deframer()
    for b in f1 + f2:
        byte_by_byte += df.feed(bytes([b]))
    both = P.Deframer().feed(f1 + f2)
    trunc = P.Deframer().feed(b"*FM,FM001,DATA,00009,5" + f2)               # first frame never ends
    junk = P.Deframer().feed(b"xx*" + f1 + b"yy")                          # noise around a frame
    flood = P.Deframer().feed(b"*FM," + b"A" * 300 + f2)                   # start marker, no end, too long
    frames = lambda items: [c for k, c in items if k == "frame"]
    checks = [("byte-by-byte delivery gives both frames", frames(byte_by_byte) == [f1, f2]),
              ("two frames in one read", frames(both) == [f1, f2]),
              ("truncated frame is dropped, next frame survives", frames(trunc) == [f2]),
              ("noise around a frame is dropped", frames(junk) == [f1]),
              ("an over-long unterminated start does not block the next frame", frames(flood) == [f2])]
    return result("deframer_unit", "unit checks of the stream deframer", {}, checks)


SCENARIOS = [("deframer_unit", sc_deframer_unit), ("normal", sc_normal), ("lost_ack", sc_lost_ack),
             ("delayed_ack", sc_delayed_ack), ("outage_sms_ok", sc_outage_sms_ok),
             ("outage_sms_fail", sc_outage_sms_fail), ("priority", sc_priority), ("heartbeat", sc_heartbeat),
             ("malformed", sc_malformed), ("crc_corrupt", sc_crc_corrupt), ("duplicates", sc_duplicates),
             ("restart", sc_restart), ("fragmentation", sc_fragmentation)]


# =====================================================================
#  Reporting
# =====================================================================
def fmt(v):
    if isinstance(v, float):
        return "n/a" if math.isnan(v) else "%.1f" % v
    return str(v)


def print_result(r):
    ok = all(c[1] for c in r["checks"])
    print("\n=== %s: %s  [%s]" % (r["name"], r["desc"], "PASS" if ok else "FAIL"))
    m = r["metrics"]
    if "generated" in m:
        print("  delivery: %s/%s accepted by server (%s %%) | by type %s" % (m["accepted"], m["generated"], fmt(m["delivery_pct"]), m["by_type"]))
        print("  ACK latency: median %s ms, p95 %s ms | confirmed %d, first round failed %d, late ACKs %d, attempt timeouts %d"
              % (fmt(m["lat_median_ms"]), fmt(m["lat_p95_ms"]), m["confirmed"], m["first_round_failed"], m["late_acks"], m["attempt_timeouts"]))
        print("  retries: %d messages needed >=1 retry (%s %%), %d attempts in total" % (m["retried"], fmt(m["retry_pct"]), m["total_attempts"]))
        print("  duplicates: %d repeats suppressed, %d duplicate rows, %d payload mismatches, %d conflicts"
              % (m["dup_suppressed"], m["dup_rows"], m["payload_mismatch"], m["conflicts"]))
        print("  size: %s bytes per FMP frame vs %s bytes for equivalent compact JSON (size baseline only)"
              % (fmt(m["frame_bytes_avg"]), fmt(m["json_bytes_avg"])))
        if m["sms_attempts"]:
            print("  SMS fallback: %d attempted, %d accepted by the stub modem. Real timing and receipt on a phone "
                  "can only be measured in the hardware trials." % (m["sms_attempts"], m["sms_accepted"]))
    elif m:
        print("  " + ", ".join("%s=%s" % (k, v) for k, v in m.items()))
    for name, passed in r["checks"]:
        print("  [%s] %s" % ("ok" if passed else "FAIL", name))


async def run_scenarios(names):
    out = []
    for name, fn in SCENARIOS:
        if names and name not in names:
            continue
        t0 = time.time()
        r = await fn()
        r["seconds"] = round(time.time() - t0, 2)
        print_result(r)
        out.append(r)
    return out


def cmd_selftest(args):
    names = args.names if getattr(args, "names", None) else None
    results = asyncio.run(run_scenarios(names))
    print("\n" + "=" * 70)
    print("%-18s %-6s %s" % ("scenario", "result", "checks passed"))
    all_ok = True
    for r in results:
        p = sum(1 for c in r["checks"] if c[1])
        ok = p == len(r["checks"])
        all_ok = all_ok and ok
        print("%-18s %-6s %d/%d   (%.1f s)" % (r["name"], "PASS" if ok else "FAIL", p, len(r["checks"]), r["seconds"]))
    path = os.path.join(os.getcwd(), "fmp_results.json")
    with open(path, "w") as f:
        json.dump([dict(name=r["name"], desc=r["desc"], metrics=r["metrics"], seconds=r["seconds"],
                        checks=[{"check": c[0], "ok": bool(c[1])} for c in r["checks"]]) for r in results],
                  f, indent=1, default=str)
    print("details saved to", path)
    return 0 if all_ok else 1


def cmd_list(args):
    for name, fn in SCENARIOS:
        print("%-16s %s" % (name, (fn.__doc__ or "").strip()))
    return 0


def cmd_device(args):
    """Live fake device: sends random readings to a running fmp_server.py."""
    async def run():
        cl = DeviceClient(args.device, args.host, args.port, args.state, ack_timeout=args.ack_timeout,
                          max_attempts=3, connect_timeout=args.ack_timeout, hb_after=args.hb_after,
                          sms=SmsStub(True))
        await cl.start()
        rng = random.Random()
        level = rng.randint(40, 120)
        for i in range(args.count):
            level = max(0, min(400, level + rng.randint(-6, 10)))
            st = level_status(level)
            seq = cl.submit("ALERT" if st == "CRITICAL" else "DATA", level, st)
            print("%s  created %s seq %05d level %d cm %s" % (time.strftime("%H:%M:%S"), "ALERT" if st == "CRITICAL" else "DATA", seq, level, st))
            await asyncio.sleep(args.interval)
        await cl.drain(30)
        done = sum(1 for r in cl.records.values() if r["delivered"] and r["type"] in P.TRACKED)
        print("finished: %d of %d tracked messages confirmed by ACK, %d unconfirmed, %d SMS fallback(s)"
              % (done, sum(1 for r in cl.records.values() if r["type"] in P.TRACKED), len(cl.unconfirmed), len(cl.sms.sent)))
        await cl.close()
    asyncio.run(run())
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description="FMP v0.1 candidate device simulator")
    sub = ap.add_subparsers(dest="cmd")
    s = sub.add_parser("selftest", help="run all scenarios (or the named ones) against an in-process server")
    s.add_argument("names", nargs="*")
    s.set_defaults(func=cmd_selftest)
    r = sub.add_parser("run", help="run named scenarios")
    r.add_argument("names", nargs="+")
    r.set_defaults(func=cmd_selftest)
    l = sub.add_parser("list", help="list scenarios")
    l.set_defaults(func=cmd_list)
    d = sub.add_parser("device", help="live fake device talking to a running server")
    d.add_argument("--host", default="127.0.0.1")
    d.add_argument("--port", type=int, default=5100)
    d.add_argument("--device", default="FM001")
    d.add_argument("--count", type=int, default=20)
    d.add_argument("--interval", type=float, default=2.0)
    d.add_argument("--ack-timeout", type=float, default=5.0)
    d.add_argument("--hb-after", type=float, default=60.0)
    d.add_argument("--state", default="fmp_device_state.json")
    d.set_defaults(func=cmd_device)
    args = ap.parse_args(argv)
    if not getattr(args, "func", None):
        ap.print_help()
        return 1
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
