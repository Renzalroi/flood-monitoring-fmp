"""FMP v0.1 (CANDIDATE) — Flood Monitoring Protocol helpers.

This module implements the candidate frame format, CRC-16/CCITT-FALSE, strict
validation, and a TCP-stream deframer. It uses only the Python standard library.

Candidate frame format (ASCII):
    *FM,<DEVICE>,<TYPE>,<SEQ>,<TYPE-DATA>,<CRC>#

The CRC covers ASCII bytes from DEVICE through the final TYPE-DATA field,
including commas between those fields. It excludes the ``*FM,`` prefix, the
comma before the CRC, the CRC digits, and the final ``#``.

Types and payload fields:
    DATA  : <level_cm>,<NORMAL|WARN|CRITICAL>
    ALERT : <level_cm>,<WARN|CRITICAL>
    HB    : OK
    ACK   : OK                (server -> device; same DEVICE and SEQ)
    ERROR : <fault_code>      (initially SENSOR_FAIL)

Nothing in this candidate specification should be treated as approved until
reviewed by the project adviser. Keep any revised wire-format constants here.
"""

import re
from collections import namedtuple

# ---------------- Candidate constants (revise here after approval) ----------------
START = b"*FM,"
END = b"#"
MAX_FRAME = 128
TYPES = ("DATA", "ALERT", "HB", "ACK", "ERROR")
TRACKED = ("DATA", "ALERT", "ERROR")  # message types that require an ACK
DEVICE_TO_SERVER = ("DATA", "ALERT", "HB", "ERROR")
SERVER_TO_DEVICE = ("ACK",)
STATUS_DATA = ("NORMAL", "WARN", "CRITICAL")
STATUS_ALERT = ("WARN", "CRITICAL")
FAULT_CODES = ("SENSOR_FAIL",)
N_DATA_FIELDS = {"DATA": 2, "ALERT": 2, "HB": 1, "ACK": 1, "ERROR": 1}

_DEVICE_RE = re.compile(r"[A-Z0-9]{3,10}\Z")
_SEQ_RE = re.compile(r"[0-9]{5}\Z")
_CRC_RE = re.compile(r"[0-9A-F]{4}\Z")
_LEVEL_RE = re.compile(r"[0-9]{1,4}\Z")  # whole centimetres, 0..9999
# Printable, non-space ASCII only. Commas are handled as field separators;
# frame marker characters are prohibited inside the covered text.
_PRINTABLE_RE = re.compile(r"[\x21-\x7e]*\Z")

Message = namedtuple("Message", "device type seq data crc")  # seq=int; data=tuple[str, ...]


# ---------------- CRC-16/CCITT-FALSE ----------------
def _make_crc_table():
    table = []
    for i in range(256):
        crc = i << 8
        for _ in range(8):
            if crc & 0x8000:
                crc = ((crc << 1) ^ 0x1021) & 0xFFFF
            else:
                crc = (crc << 1) & 0xFFFF
        table.append(crc)
    return tuple(table)


_CRC_TABLE = _make_crc_table()


def crc16(data):
    """Return CRC-16/CCITT-FALSE for *data* (bytes-like object).

    Parameters match the ESP32 firmware: polynomial 0x1021, init 0xFFFF,
    no reflection, xorout 0x0000. Standard check: b"123456789" -> 0x29B1.
    """
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise TypeError("crc16() requires a bytes-like object")

    crc = 0xFFFF
    for byte in data:
        crc = ((crc << 8) & 0xFFFF) ^ _CRC_TABLE[((crc >> 8) ^ byte) & 0xFF]
    return crc


# ---------------- Errors and validation helpers ----------------
class FrameError(ValueError):
    """A rejected frame; ``code`` is suitable for a short server log entry."""

    def __init__(self, code, detail=""):
        self.code = code
        self.detail = detail
        message = "%s: %s" % (code, detail) if detail else code
        super().__init__(message)


def _validate_covered_text(covered):
    if not isinstance(covered, str):
        raise TypeError("covered must be a str")
    if not _PRINTABLE_RE.fullmatch(covered) or "*" in covered or "#" in covered:
        raise FrameError("FORMAT", "covered text must be printable non-space ASCII without * or #")
    try:
        return covered.encode("ascii")
    except UnicodeEncodeError as exc:
        raise FrameError("NON_ASCII") from exc


def frame_from_covered(covered, crc_text=None):
    """Wrap ``DEVICE,TYPE,SEQ,...`` in a frame.

    Supplying *crc_text* is useful for negative tests (e.g. deliberately wrong
    CRC); its syntax is checked, but its value is not verified by this helper.
    Use :func:`parse` to validate the completed frame.
    """
    covered_bytes = _validate_covered_text(covered)
    if crc_text is None:
        crc_text = "%04X" % crc16(covered_bytes)
    elif not isinstance(crc_text, str) or not _CRC_RE.fullmatch(crc_text):
        raise FrameError("BAD_CRC_FORMAT", repr(crc_text))

    frame = START + covered_bytes + b"," + crc_text.encode("ascii") + END
    if len(frame) > MAX_FRAME:
        raise FrameError("TOO_LONG", "%d bytes (maximum %d)" % (len(frame), MAX_FRAME))
    return frame


def _validate_data(mtype, data):
    if mtype not in N_DATA_FIELDS:
        raise FrameError("BAD_TYPE", mtype)
    if len(data) != N_DATA_FIELDS[mtype]:
        raise FrameError("FIELD_COUNT", "%s requires %d data field(s)" % (mtype, N_DATA_FIELDS[mtype]))

    if mtype in ("DATA", "ALERT"):
        allowed_status = STATUS_DATA if mtype == "DATA" else STATUS_ALERT
        if not _LEVEL_RE.fullmatch(data[0]) or data[1] not in allowed_status:
            raise FrameError("BAD_VALUE", ",".join(data))
    elif mtype in ("HB", "ACK"):
        if data[0] != "OK":
            raise FrameError("BAD_VALUE", data[0])
    elif mtype == "ERROR":
        if data[0] not in FAULT_CODES:
            raise FrameError("BAD_VALUE", data[0])


def build(device, mtype, seq, *data):
    """Build a validated frame and return it as bytes.

    ``seq`` must be an integer from 0 through 99999. Data values are converted
    to strings, then validated against the candidate protocol before returning.
    """
    if not isinstance(device, str) or not _DEVICE_RE.fullmatch(device):
        raise FrameError("BAD_DEVICE", repr(device))
    if not isinstance(mtype, str) or mtype not in TYPES:
        raise FrameError("BAD_TYPE", repr(mtype))
    if isinstance(seq, bool) or not isinstance(seq, int) or not 0 <= seq <= 99999:
        raise FrameError("BAD_SEQ", repr(seq))

    data_text = tuple(str(value) for value in data)
    _validate_data(mtype, data_text)
    covered = ",".join((device, mtype, "%05d" % seq) + data_text)
    frame = frame_from_covered(covered)

    # Keep construction and parsing rules aligned; this also guards MAX_FRAME.
    parse(frame)
    return frame


def parse(frame, direction=None):
    """Validate one complete frame (bytes-like) and return a ``Message``.

    Raises :class:`FrameError` with a short ``code`` for malformed frames.
    By default, both directions are accepted. Optionally set ``direction`` to
    ``"device_to_server"`` or ``"server_to_device"`` to enforce message direction.
    """
    if not isinstance(frame, (bytes, bytearray, memoryview)):
        raise TypeError("parse() requires a bytes-like frame")
    frame = bytes(frame)

    if len(frame) > MAX_FRAME:
        raise FrameError("TOO_LONG", "%d bytes (maximum %d)" % (len(frame), MAX_FRAME))
    if not frame.startswith(START) or not frame.endswith(END):
        raise FrameError("FORMAT", "missing *FM, prefix or # terminator")

    body_bytes = frame[len(START):-len(END)]
    try:
        text = body_bytes.decode("ascii")
    except UnicodeDecodeError as exc:
        raise FrameError("NON_ASCII") from exc

    if not _PRINTABLE_RE.fullmatch(text) or "*" in text or "#" in text:
        raise FrameError("FORMAT", "illegal character")

    fields = text.split(",")
    if len(fields) < 5:
        raise FrameError("FIELD_COUNT", "%d fields" % len(fields))

    crc_text = fields[-1]
    if not _CRC_RE.fullmatch(crc_text):
        raise FrameError("BAD_CRC_FORMAT", crc_text)

    covered = ",".join(fields[:-1])
    if crc16(covered.encode("ascii")) != int(crc_text, 16):
        raise FrameError("BAD_CRC", crc_text)

    device, mtype, seq_text = fields[0], fields[1], fields[2]
    if not _DEVICE_RE.fullmatch(device):
        raise FrameError("BAD_DEVICE", device)
    if mtype not in TYPES:
        raise FrameError("BAD_TYPE", mtype)
    if not _SEQ_RE.fullmatch(seq_text):
        raise FrameError("BAD_SEQ", seq_text)
    if direction is not None:
        allowed_by_direction = {
            "device_to_server": DEVICE_TO_SERVER,
            "server_to_device": SERVER_TO_DEVICE,
        }
        if direction not in allowed_by_direction:
            raise ValueError("direction must be 'device_to_server', 'server_to_device', or None")
        if mtype not in allowed_by_direction[direction]:
            raise FrameError("BAD_DIRECTION", "%s is not valid for %s" % (mtype, direction))

    data = tuple(fields[3:-1])
    _validate_data(mtype, data)
    return Message(device, mtype, int(seq_text), data, crc_text)


def requires_ack(message_or_type):
    """Return whether a candidate message type requires an ACK.

    Accepts either a type string (e.g. ``"DATA"``) or a parsed ``Message``.
    ``HB`` does not require an ACK under this candidate specification.
    """
    mtype = message_or_type.type if isinstance(message_or_type, Message) else message_or_type
    if mtype not in TYPES:
        raise FrameError("BAD_TYPE", repr(mtype))
    return mtype in TRACKED


# ---------------- TCP stream deframer ----------------
class Deframer:
    """Split an arbitrary TCP byte stream into complete FMP frames and junk.

    ``feed(data)`` returns a list of ``("frame", bytes)`` and ``("junk", bytes)``
    pairs. It handles frames split across reads, multiple frames in one read,
    garbage between frames, and a truncated frame followed by a new ``*FM,``.

    A TCP read is not guaranteed to align with frame boundaries. Always feed
    the byte stream through this class rather than assuming one ``recv()`` or
    ``client.read()`` call contains exactly one frame.
    """

    def __init__(self):
        self.buf = bytearray()

    @staticmethod
    def _partial_start_suffix_length(buf):
        """Length of the longest suffix that could be the start of START."""
        for size in range(len(START) - 1, 0, -1):
            if buf.endswith(START[:size]):
                return size
        return 0

    def feed(self, data):
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("Deframer.feed() requires bytes-like data")
        if not data:
            return []

        incoming = bytes(data)
        out = []
        # Process bounded chunks so one unexpectedly large read does not leave
        # a correspondingly large unparsed buffer in memory.
        chunk_size = MAX_FRAME * 16
        for offset in range(0, len(incoming), chunk_size):
            self.buf.extend(incoming[offset:offset + chunk_size])
            self._extract(out)
        return out

    def _extract(self, out):
        buf = self.buf
        while buf:
            start_at = buf.find(START)
            if start_at < 0:
                keep = self._partial_start_suffix_length(buf)
                cut = len(buf) - keep
                if cut:
                    out.append(("junk", bytes(buf[:cut])))
                    del buf[:cut]
                return

            if start_at > 0:
                out.append(("junk", bytes(buf[:start_at])))
                del buf[:start_at]

            # The buffer now begins with START.
            end_at = buf.find(END, len(START))
            next_start = buf.find(START, len(START))

            # A fresh start before the next terminator means the current frame
            # was truncated. Drop the truncated prefix and resynchronise.
            if next_start >= 0 and (end_at < 0 or next_start < end_at):
                out.append(("junk", bytes(buf[:next_start])))
                del buf[:next_start]
                continue

            if end_at >= 0:
                frame_end = end_at + len(END)
                frame = bytes(buf[:frame_end])
                del buf[:frame_end]
                if len(frame) > MAX_FRAME:
                    out.append(("junk", frame))
                else:
                    out.append(("frame", frame))
                continue

            # No end marker and no later start marker. If the candidate is
            # already too long, discard it but preserve a possible partial
            # START suffix for recovery on the next feed().
            if len(buf) > MAX_FRAME:
                keep = self._partial_start_suffix_length(buf)
                cut = len(buf) - keep
                if cut:
                    out.append(("junk", bytes(buf[:cut])))
                    del buf[:cut]
                return

            # Incomplete but still within the frame limit; wait for more bytes.
            return


# ---------------- Self-test: python fmp_proto.py ----------------
def _self_test():
    assert crc16(b"123456789") == 0x29B1

    example = build("FM001", "ALERT", 43, 185, "CRITICAL")
    assert example == b"*FM,FM001,ALERT,00043,185,CRITICAL,1877#"
    assert parse(example) == Message("FM001", "ALERT", 43, ("185", "CRITICAL"), "1877")

    data_frame = build("FM001", "DATA", 1, 42, "NORMAL")
    ack_frame = build("FM001", "ACK", 1, "OK")
    assert parse(data_frame).type == "DATA"
    assert parse(ack_frame).type == "ACK"
    assert parse(data_frame, direction="device_to_server").type == "DATA"
    assert parse(ack_frame, direction="server_to_device").type == "ACK"
    assert requires_ack("DATA") is True
    assert requires_ack("HB") is False
    try:
        parse(ack_frame, direction="device_to_server")
    except FrameError as exc:
        assert exc.code == "BAD_DIRECTION"
    else:
        raise AssertionError("direction mismatch was accepted")

    # Split frame, joined frames, and garbage recovery.
    d = Deframer()
    assert d.feed(example[:7]) == []
    assert d.feed(example[7:]) == [("frame", example)]

    d = Deframer()
    result = d.feed(b"noise" + data_frame + ack_frame)
    assert result == [("junk", b"noise"), ("frame", data_frame), ("frame", ack_frame)]

    # Bad CRC should be rejected by parse(), even though a deframer can frame it.
    corrupt = frame_from_covered("FM001,DATA,00001,42,NORMAL", "0000")
    try:
        parse(corrupt)
    except FrameError as exc:
        assert exc.code == "BAD_CRC"
    else:
        raise AssertionError("corrupt CRC was accepted")

    print(example.decode("ascii"))
    print("FMP protocol self-test OK")


if __name__ == "__main__":
    _self_test()
