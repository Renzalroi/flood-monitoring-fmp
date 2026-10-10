"""Automated tests for the FMP protocol module and server.

Run from the repository folder:
    python -m unittest discover -s tests -v
"""

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "server"))

import fmp_proto as P  # noqa: E402
import fmp_server as S  # noqa: E402


class TestCrc(unittest.TestCase):
    def test_standard_check_value(self):
        self.assertEqual(P.crc16(b"123456789"), 0x29B1)

    def test_covered_span(self):
        # The CRC covers the text between "*FM," and the comma before the CRC.
        self.assertEqual("%04X" % P.crc16(b"FM001,DATA,00537,41,NORMAL"), "E402")


class TestRealFrames(unittest.TestCase):
    """Frames exchanged over Globe 2G GPRS on 2026-10-09."""

    def test_device_frames_parse(self):
        for frame, seq in ((b"*FM,FM001,DATA,00537,41,NORMAL,E402#", 537),
                           (b"*FM,FM001,DATA,00538,41,NORMAL,6F31#", 538)):
            m = P.parse(frame, direction="device_to_server")
            self.assertEqual((m.device, m.type, m.seq, m.data), ("FM001", "DATA", seq, ("41", "NORMAL")))

    def test_server_ack_parses(self):
        m = P.parse(b"*FM,FM001,ACK,00538,OK,F1B0#", direction="server_to_device")
        self.assertEqual((m.type, m.seq), ("ACK", 538))

    def test_build_matches_real_frame(self):
        self.assertEqual(P.build("FM001", "DATA", 538, 41, "NORMAL"), b"*FM,FM001,DATA,00538,41,NORMAL,6F31#")

    def test_wrong_crc_spans_rejected(self):
        # The two hand-typed frames that the server rejected on 2026-10-09.
        for crc in ("B725", "1F01"):
            with self.assertRaises(P.FrameError) as ctx:
                P.parse(("*FM,FM001,DATA,00537,41,NORMAL,%s#" % crc).encode())
            self.assertEqual(ctx.exception.code, "BAD_CRC")


class TestValidation(unittest.TestCase):
    def assertCode(self, frame, code):
        with self.assertRaises(P.FrameError) as ctx:
            P.parse(frame)
        self.assertEqual(ctx.exception.code, code)

    def test_lowercase_crc(self):
        self.assertCode(b"*FM,FM001,DATA,00537,41,NORMAL,e402#", "BAD_CRC_FORMAT")

    def test_missing_terminator(self):
        self.assertCode(b"*FM,FM001,DATA,00537,41,NORMAL,E402\r\n", "FORMAT")

    def test_alert_cannot_be_normal(self):
        self.assertCode(P.frame_from_covered("FM001,ALERT,00001,41,NORMAL"), "BAD_VALUE")

    def test_empty_level(self):
        self.assertCode(P.frame_from_covered("FM001,DATA,00002,,NORMAL"), "BAD_VALUE")

    def test_seq_above_five_digits(self):
        with self.assertRaises(P.FrameError) as ctx:
            P.build("FM001", "DATA", 100000, 0, "NORMAL")
        self.assertEqual(ctx.exception.code, "BAD_SEQ")


class TestDeframer(unittest.TestCase):
    def test_modem_noise_around_ack(self):
        d = P.Deframer()
        out = d.feed(b"\r\nSEND OK\r\n*FM,FM001,ACK,00538,OK,F1B0#\r\n")
        self.assertIn(("frame", b"*FM,FM001,ACK,00538,OK,F1B0#"), out)

    def test_split_across_reads(self):
        frame = P.build("FM001", "DATA", 1, 42, "NORMAL")
        d = P.Deframer()
        self.assertEqual(d.feed(frame[:9]), [])
        self.assertEqual(d.feed(frame[9:]), [("frame", frame)])

    def test_truncated_frame_then_new_frame(self):
        d = P.Deframer()
        out = d.feed(b"*FM,FM001,DATA,0000*FM,FM001,ACK,00538,OK,F1B0#")
        self.assertEqual(out[-1], ("frame", b"*FM,FM001,ACK,00538,OK,F1B0#"))


class TestServer(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.server = S.FmpServer(db_path=os.path.join(self.tmp.name, "t.db"), devices=("FM001",))

    def tearDown(self):
        self.server.close_db()
        self.tmp.cleanup()

    def send(self, mtype, seq, *data):
        return self.server.handle_frame(P.build("FM001", mtype, seq, *data))

    def last_event(self):
        return self.server.db.execute("SELECT event FROM log ORDER BY id DESC LIMIT 1").fetchone()[0]

    def device_row(self):
        return self.server.db.execute("SELECT last_seq, last_level, last_status FROM devices").fetchone()

    def stored(self, seq):
        return self.server.db.execute("SELECT 1 FROM messages WHERE seq=?", (seq,)).fetchone() is not None

    def test_ack_after_store(self):
        ack = self.send("DATA", 537, 41, "NORMAL")
        self.assertEqual(ack, b"*FM,FM001,ACK,00537,OK,255E#")
        self.assertTrue(self.stored(537))

    def test_heartbeat_is_not_acked(self):
        self.assertIsNone(self.send("HB", 1, "OK"))

    def test_lost_ack_retry_is_acked_again(self):
        self.send("DATA", 10, 41, "NORMAL")
        self.assertIsNotNone(self.send("DATA", 10, 41, "NORMAL"))
        self.assertEqual(self.last_event(), "DUP_IDENTICAL")
        self.assertEqual(self.server.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0], 1)

    def test_same_seq_different_content_is_conflict(self):
        self.send("DATA", 10, 41, "NORMAL")
        self.assertIsNone(self.send("DATA", 10, 42, "NORMAL"))
        self.assertEqual(self.last_event(), "CONFLICT")

    def test_unknown_device_rejected(self):
        self.assertIsNone(self.server.handle_frame(P.build("FM999", "DATA", 1, 41, "NORMAL")))
        self.assertEqual(self.last_event(), "REJECT_UNKNOWN_DEVICE")

    def test_bad_crc_not_stored(self):
        self.assertIsNone(self.server.handle_frame(b"*FM,FM001,DATA,00537,41,NORMAL,B725#"))
        self.assertEqual(self.last_event(), "REJECT_BAD_CRC")
        self.assertFalse(self.stored(537))

    def test_outage_replay_seq_gap_is_not_loss(self):
        # After an outage the device sends the newer ALERT first, then older DATA.
        # The server logs SEQ_GAP, but nothing is actually missing.
        self.send("DATA", 100, 40, "NORMAL")
        self.send("ALERT", 105, 70, "CRITICAL")
        for seq in range(101, 105):
            self.send("DATA", seq, 41, "NORMAL")
        events = [e for (e,) in self.server.db.execute("SELECT event FROM log")]
        self.assertIn("SEQ_GAP", events)
        self.assertTrue(all(self.stored(s) for s in range(100, 106)))
        self.assertEqual(self.device_row(), (105, 70, "CRITICAL"))

    def test_known_limitation_seq_wraparound(self):
        # Documents current behaviour; see README "Known limitations".
        self.send("DATA", 0, 30, "NORMAL")
        self.send("DATA", 99999, 50, "NORMAL")
        self.assertIsNone(self.send("DATA", 0, 70, "WARN"))      # conflict, no ACK
        self.assertIsNotNone(self.send("DATA", 1, 80, "CRITICAL"))
        self.assertEqual(self.device_row(), (99999, 50, "NORMAL"))  # dashboard does not update


if __name__ == "__main__":
    unittest.main()
