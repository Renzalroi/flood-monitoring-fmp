"""FMP v0.1 (CANDIDATE) TCP server.

Receives *FM,...# frames, validates them with fmp_proto.py, stores accepted
messages in SQLite, and returns an FMP ACK for DATA / ALERT / ERROR only after
its database transaction has committed.

Typical local/Pinggy setup (run from the project folder):
    python fmp_server.py serve --port 5100 --devices FM001
    python fmp_server.py status --db fmp.db

Security note:
    The server defaults to 127.0.0.1 (this computer only), which is appropriate
    when Pinggy forwards traffic to localhost:5100. Use --host 0.0.0.0 only when
    you intentionally need other machines to reach this server and have
    configured suitable firewall/network protections. This candidate protocol
    has no authentication or encryption; do not expose it directly to the
    public internet without adding those protections.

Only the Python standard library is used, plus the companion fmp_proto.py file.
"""

import argparse
import asyncio
import os
import random
import sqlite3
import sys
import time
from typing import Optional

import fmp_proto as P

STALE_AFTER_S = 180  # provisional candidate value; confirm with the adviser

SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    device TEXT NOT NULL,
    seq INTEGER NOT NULL,
    type TEXT NOT NULL,
    payload TEXT NOT NULL,
    received_at REAL NOT NULL,
    PRIMARY KEY (device, seq)
);
CREATE TABLE IF NOT EXISTS devices (
    device TEXT PRIMARY KEY,
    last_seen REAL,
    last_seq INTEGER,
    last_level INTEGER,
    last_status TEXT
);
CREATE TABLE IF NOT EXISTS log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    device TEXT,
    event TEXT NOT NULL,
    detail TEXT
);
CREATE INDEX IF NOT EXISTS idx_messages_device_received
    ON messages(device, received_at);
CREATE INDEX IF NOT EXISTS idx_messages_type_received
    ON messages(type, received_at);
CREATE INDEX IF NOT EXISTS idx_log_ts ON log(ts);
CREATE INDEX IF NOT EXISTS idx_log_device_ts ON log(device, ts);
"""


class FmpServer:
    """Single-event-loop TCP server with transactional SQLite persistence."""

    def __init__(
        self,
        db_path="fmp.db",
        devices=("FM001",),
        host="127.0.0.1",
        port=5100,
        ack_drop=0.0,
        ack_delay=(0.0, 0.0),
        seed=None,
        verbose=False,
    ):
        if not 0 <= int(port) <= 65535:
            raise ValueError("port must be between 0 and 65535")
        if not 0.0 <= float(ack_drop) <= 1.0:
            raise ValueError("ack_drop must be between 0.0 and 1.0")
        if len(ack_delay) != 2 or ack_delay[0] < 0 or ack_delay[1] < ack_delay[0]:
            raise ValueError("ack_delay must be a non-negative (minimum, maximum) pair")

        self.db_path = os.path.abspath(os.path.expanduser(db_path))
        self.devices = set(devices) if devices else None
        self.host = host
        self.port = int(port)
        self.ack_drop = float(ack_drop)
        self.ack_delay = (float(ack_delay[0]), float(ack_delay[1]))
        self.rng = random.Random(seed)
        self.verbose = bool(verbose)
        self.down = False  # test hook: swallow received frames and do not ACK
        self.swallowed = 0
        self.junk_bytes = 0
        self._server = None
        self._writers = set()
        self._db_closed = False

        parent = os.path.dirname(self.db_path)
        if parent and not os.path.isdir(parent):
            raise FileNotFoundError("Database folder does not exist: %s" % parent)

        self.db = sqlite3.connect(self.db_path, timeout=10.0)
        # WAL lets the read-only dashboard query while the server continues writing.
        self.db.execute("PRAGMA busy_timeout = 10000")
        self.db.execute("PRAGMA journal_mode = WAL")
        # A committed message should be durable before we tell the device it succeeded.
        self.db.execute("PRAGMA synchronous = FULL")
        self.db.executescript(SCHEMA)
        self.db.commit()

    # ---------------- logging ----------------
    def _log(self, event, device, detail=""):
        self.db.execute(
            "INSERT INTO log (ts, device, event, detail) VALUES (?,?,?,?)",
            (time.time(), device, event, detail),
        )
        if self.verbose:
            print(
                "%s  %-23s %-8s %s"
                % (time.strftime("%Y-%m-%d %H:%M:%S"), event, device or "-", detail),
                flush=True,
            )

    def _commit_log(self, event, device, detail=""):
        """Persist a single log event without leaving an open transaction."""
        with self.db:
            self._log(event, device, detail)

    # ---------------- one complete frame ----------------
    def handle_frame(self, frame):
        """Process one complete frame; return ACK bytes or None.

        The SQLite transaction (including the message row) commits before this
        method returns an ACK, so callers cannot send a success ACK prematurely.
        """
        now = time.time()
        try:
            message = P.parse(frame)
        except P.FrameError as exc:
            self._commit_log(
                "REJECT_" + exc.code,
                None,
                "%s | %r" % (exc.detail, bytes(frame[:70])),
            )
            return None

        if message.type not in P.DEVICE_TO_SERVER:
            self._commit_log(
                "REJECT_DIRECTION",
                message.device,
                "%s is not a device-to-server type" % message.type,
            )
            return None

        if self.devices is not None and message.device not in self.devices:
            self._commit_log(
                "REJECT_UNKNOWN_DEVICE", message.device, repr(bytes(frame[:70]))
            )
            return None

        tracked = message.type in P.TRACKED
        payload = ",".join((message.type,) + message.data)
        ack = P.build(message.device, "ACK", message.seq, "OK") if tracked else None

        # Using a transaction protects the messages/devices/log updates as one
        # unit. If any SQL operation fails, the transaction rolls back and no
        # ACK is returned to the network handler.
        with self.db:
            existing = self.db.execute(
                "SELECT payload FROM messages WHERE device=? AND seq=?",
                (message.device, message.seq),
            ).fetchone()

            if existing is not None:
                # A well-formed repeat refreshes liveness. Do not create a second
                # message row for the same (device, sequence) key.
                self.db.execute(
                    "INSERT INTO devices (device, last_seen) VALUES (?,?) "
                    "ON CONFLICT(device) DO UPDATE SET last_seen=excluded.last_seen",
                    (message.device, now),
                )
                if existing[0] == payload:
                    self._log(
                        "DUP_IDENTICAL",
                        message.device,
                        "seq %05d %s" % (message.seq, payload),
                    )
                    return ack

                self._log(
                    "CONFLICT",
                    message.device,
                    "seq %05d stored=%s new=%s"
                    % (message.seq, existing[0], payload),
                )
                return None

            device_row = self.db.execute(
                "SELECT last_seq FROM devices WHERE device=?", (message.device,)
            ).fetchone()
            last_seq = device_row[0] if device_row else None
            if last_seq is not None and message.seq > last_seq + 1:
                self._log(
                    "SEQ_GAP",
                    message.device,
                    "expected %05d got %05d" % (last_seq + 1, message.seq),
                )
            elif last_seq is not None and message.seq < last_seq:
                self._log(
                    "SEQ_OUT_OF_ORDER",
                    message.device,
                    "last %05d got %05d" % (last_seq, message.seq),
                )

            self.db.execute(
                "INSERT INTO messages (device, seq, type, payload, received_at) "
                "VALUES (?,?,?,?,?)",
                (message.device, message.seq, message.type, payload, now),
            )

            level = None
            status = None
            if message.type in ("DATA", "ALERT"):
                level, status = int(message.data[0]), message.data[1]
            elif message.type == "ERROR":
                status = "ERROR:" + message.data[0]

            # last_seen always follows the latest valid frame. The summary level
            # and status, however, must not be overwritten by an older out-of-
            # order message. last_seq remains the highest observed sequence.
            self.db.execute(
                """
                INSERT INTO devices
                    (device, last_seen, last_seq, last_level, last_status)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(device) DO UPDATE SET
                    last_seen = excluded.last_seen,
                    last_level = CASE
                        WHEN excluded.last_seq >= COALESCE(devices.last_seq, -1)
                             AND excluded.last_level IS NOT NULL
                        THEN excluded.last_level ELSE devices.last_level END,
                    last_status = CASE
                        WHEN excluded.last_seq >= COALESCE(devices.last_seq, -1)
                             AND excluded.last_status IS NOT NULL
                        THEN excluded.last_status ELSE devices.last_status END,
                    last_seq = MAX(COALESCE(devices.last_seq, -1), excluded.last_seq)
                """,
                (message.device, now, message.seq, level, status),
            )
            # The context manager commits on normal exit before ACK is returned.

        return ack

    # ---------------- network ----------------
    async def _handle(self, reader, writer):
        self._writers.add(writer)
        deframer = P.Deframer()
        peer = writer.get_extra_info("peername")
        if self.verbose:
            print("TCP client connected: %s" % (peer,), flush=True)

        try:
            while True:
                data = await reader.read(1024)
                if not data:
                    break

                for kind, chunk in deframer.feed(data):
                    if self.down:
                        self.swallowed += 1
                        continue

                    if kind == "junk":
                        self.junk_bytes += len(chunk)
                        self._commit_log(
                            "REJECT_JUNK", None, repr(bytes(chunk[:70]))
                        )
                        continue

                    try:
                        ack = self.handle_frame(chunk)
                    except sqlite3.Error as exc:
                        # No ACK after a persistence failure. The device can retry.
                        print(
                            "DATABASE ERROR while processing frame from %s: %s"
                            % (peer, exc),
                            file=sys.stderr,
                            flush=True,
                        )
                        return

                    if ack is not None:
                        await self._send_ack(writer, ack)

        except asyncio.CancelledError:
            raise
        except (ConnectionError, OSError) as exc:
            if self.verbose:
                print("TCP connection ended for %s: %s" % (peer, exc), flush=True)
        except sqlite3.Error as exc:
            print(
                "DATABASE ERROR for client %s: %s" % (peer, exc),
                file=sys.stderr,
                flush=True,
            )
        except Exception as exc:
            # Prevent one bad client task from failing silently. Keep details
            # useful for development, but do not dump packet contents/secrets.
            print(
                "UNEXPECTED CLIENT HANDLER ERROR for %s: %s: %s"
                % (peer, type(exc).__name__, exc),
                file=sys.stderr,
                flush=True,
            )
        finally:
            self._writers.discard(writer)
            writer.close()
            try:
                await writer.wait_closed()
            except (ConnectionError, OSError):
                pass
            if self.verbose:
                print("TCP client disconnected: %s" % (peer,), flush=True)

    async def _send_ack(self, writer, ack):
        if self.ack_drop and self.rng.random() < self.ack_drop:
            try:
                parsed = P.parse(ack)
                self._commit_log(
                    "ACK_DROPPED_TEST",
                    parsed.device,
                    ack.decode("ascii", errors="replace"),
                )
            except (P.FrameError, sqlite3.Error) as exc:
                print("Could not record test ACK drop: %s" % exc, file=sys.stderr)
            return

        low, high = self.ack_delay
        if high > 0:
            await asyncio.sleep(self.rng.uniform(low, high))
        if writer.is_closing():
            return

        try:
            writer.write(ack)
            await writer.drain()
            if self.verbose:
                print("TX ACK %s" % ack.decode("ascii", errors="replace"), flush=True)
        except (ConnectionError, OSError):
            # The database record has already committed. A device retry will be
            # recognised as DUP_IDENTICAL and ACKed again.
            return

    async def start(self):
        self._server = await asyncio.start_server(self._handle, self.host, self.port)
        self.port = self._server.sockets[0].getsockname()[1]

    async def stop(self):
        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except (asyncio.TimeoutError, OSError):
                pass
            self._server = None

        writers = list(self._writers)
        for writer in writers:
            writer.close()
        if writers:
            await asyncio.gather(
                *(writer.wait_closed() for writer in writers), return_exceptions=True
            )

    def close_db(self):
        if self._db_closed:
            return
        self._db_closed = True
        try:
            self.db.commit()
            self.db.close()
        except sqlite3.Error:
            pass


# ---------------- CLI helpers ----------------
def communication_state(last_seen, now=None, stale_after=STALE_AFTER_S):
    """Return NEVER, OK, or STALE based on time since a valid frame was received."""
    now = time.time() if now is None else now
    if last_seen is None:
        return "NEVER"
    return "OK" if now - last_seen <= stale_after else "STALE"


def cmd_status(args):
    db_path = os.path.abspath(os.path.expanduser(args.db))
    if not os.path.isfile(db_path):
        print("Database not found: %s" % db_path, file=sys.stderr)
        print("Start the server first, or specify the correct path with --db.", file=sys.stderr)
        return 2
    if args.n < 1:
        print("--n must be at least 1", file=sys.stderr)
        return 2

    try:
        # Check existence before connecting: sqlite3.connect() otherwise creates
        # an empty database, which can hide a wrong --db path.
        db = sqlite3.connect(db_path, timeout=5.0)
        try:
            db.execute("PRAGMA query_only = ON")
            now = time.time()
            print("Database: %s" % db_path)
            print("Devices (communication is STALE after %d s of silence):" % STALE_AFTER_S)
            for dev, seen, seq, level, status in db.execute(
                "SELECT device, last_seen, last_seq, last_level, last_status "
                "FROM devices ORDER BY device"
            ):
                age = now - seen if seen is not None else None
                age_text = "%6.0f s ago" % age if age is not None else "unknown age"
                print(
                    "  %-8s %-6s last seen %s | seq %s | level %s cm | %s"
                    % (
                        dev,
                        communication_state(seen, now),
                        age_text,
                        ("%05d" % seq) if seq is not None else "-",
                        level if level is not None else "-",
                        status or "-",
                    )
                )

            print(
                "\nMessages stored by type:",
                dict(db.execute("SELECT type, COUNT(*) FROM messages GROUP BY type")),
            )
            print(
                "Log events:",
                dict(db.execute("SELECT event, COUNT(*) FROM log GROUP BY event")),
            )
            print("\nLast %d messages (oldest to newest):" % args.n)
            rows = db.execute(
                "SELECT received_at, device, seq, payload FROM messages "
                "ORDER BY received_at DESC, rowid DESC LIMIT ?",
                (args.n,),
            ).fetchall()
            for ts, dev, seq, payload in reversed(rows):
                print(
                    "  %s  %s  %05d  %s"
                    % (
                        time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts)),
                        dev,
                        seq,
                        payload,
                    )
                )
        finally:
            db.close()
    except sqlite3.Error as exc:
        print("Could not read database %s: %s" % (db_path, exc), file=sys.stderr)
        return 2
    return 0


def cmd_serve(args):
    devices = [item.strip().upper() for item in args.devices.split(",") if item.strip()] or None
    if not 0.0 <= args.ack_drop <= 1.0:
        print("--ack-drop must be between 0.0 and 1.0", file=sys.stderr)
        return 2
    if args.ack_delay < 0:
        print("--ack-delay cannot be negative", file=sys.stderr)
        return 2
    if not 0 <= args.port <= 65535:
        print("--port must be between 0 and 65535", file=sys.stderr)
        return 2

    server = None

    async def run():
        nonlocal server
        server = FmpServer(
            db_path=args.db,
            devices=devices,
            host=args.host,
            port=args.port,
            ack_drop=args.ack_drop,
            ack_delay=(0.0, args.ack_delay),
            verbose=True,
        )
        try:
            await server.start()
            print(
                "FMP server listening on %s:%d | db=%s | devices=%s | stale_after=%ds"
                % (
                    args.host,
                    server.port,
                    server.db_path,
                    ",".join(devices) if devices else "ANY",
                    STALE_AFTER_S,
                ),
                flush=True,
            )
            if args.host == "127.0.0.1" or args.host == "localhost":
                print(
                    "Local-only listener: suitable for a tunnel forwarding to localhost:%d."
                    % server.port,
                    flush=True,
                )
            elif args.host in ("0.0.0.0", "::"):
                print(
                    "WARNING: listener is bound to all interfaces. Configure a firewall; "
                    "this candidate protocol has no authentication or encryption.",
                    file=sys.stderr,
                    flush=True,
                )
            await asyncio.Event().wait()
        finally:
            await server.stop()
            server.close_db()

    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        print("\nFMP server stopped.", flush=True)
    except (OSError, sqlite3.Error, ValueError) as exc:
        print("Could not start FMP server: %s" % exc, file=sys.stderr, flush=True)
        if server is not None:
            server.close_db()
        return 1
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description="FMP v0.1 candidate TCP server")
    subparsers = parser.add_subparsers(dest="cmd")

    serve = subparsers.add_parser("serve", help="run the TCP server")
    serve.add_argument(
        "--host",
        default="127.0.0.1",
        help="bind address; default 127.0.0.1 for local/tunnel use; use 0.0.0.0 only intentionally",
    )
    serve.add_argument("--port", type=int, default=5100)
    serve.add_argument("--db", default="fmp.db", help="SQLite database path")
    serve.add_argument("--devices", default="FM001", help="comma-separated accepted device IDs")
    serve.add_argument(
        "--ack-drop", type=float, default=0.0,
        help="TEST ONLY: probability of dropping an ACK (0.0 to 1.0)",
    )
    serve.add_argument(
        "--ack-delay", type=float, default=0.0,
        help="TEST ONLY: maximum random ACK delay in seconds",
    )
    serve.set_defaults(func=cmd_serve)

    status = subparsers.add_parser("status", help="inspect an existing database without creating one")
    status.add_argument("--db", default="fmp.db", help="SQLite database path")
    status.add_argument("-n", type=int, default=10, help="number of recent messages to show")
    status.set_defaults(func=cmd_status)

    args = parser.parse_args(argv)
    if not getattr(args, "func", None):
        parser.print_help()
        return 1
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
