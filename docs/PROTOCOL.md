# Flood Monitoring Protocol (FMP) v0.1

Status: candidate, pending adviser approval. The reference implementation is
`server/fmp_proto.py`; if this document and the code disagree, the code wins and
this document must be fixed.

## Frame

```
*FM,<DEVICE>,<TYPE>,<SEQ>,<TYPE-DATA>,<CRC>#
```

| Field | Rule | Example |
|---|---|---|
| Start | literal `*FM,` | `*FM,` |
| DEVICE | 3 to 10 uppercase letters or digits | `FM001` |
| TYPE | `DATA`, `ALERT`, `HB`, `ACK`, `ERROR` | `DATA` |
| SEQ | exactly 5 digits, 00000 to 99999 | `00538` |
| TYPE-DATA | depends on TYPE (below) | `41,NORMAL` |
| CRC | 4 uppercase hex digits | `6F31` |
| End | literal `#` | `#` |

Maximum frame length: 128 bytes. Only printable ASCII; no spaces, `*` or `#`
inside the frame.

## Types

| TYPE | Direction | TYPE-DATA | Needs ACK |
|---|---|---|---|
| DATA | device to server | `<level_cm>,<NORMAL\|WARN\|CRITICAL>` | yes |
| ALERT | device to server | `<level_cm>,<WARN\|CRITICAL>` | yes |
| ERROR | device to server | `SENSOR_FAIL` | yes |
| HB | device to server | `OK` | no |
| ACK | server to device | `OK` (same DEVICE and SEQ as the frame it confirms) | no |

`level_cm` is a whole number of centimetres, 0 to 9999.

## Checksum

CRC-16/CCITT-FALSE: polynomial 0x1021, initial value 0xFFFF, no reflection, no
final XOR. Check value: `123456789` gives `29B1`.

The CRC covers the text **between** `*FM,` and the comma before the CRC.

```
*FM,FM001,DATA,00537,41,NORMAL,E402#
    |----- covered text -----|
    FM001,DATA,00537,41,NORMAL  ->  CRC E402
```

## Delivery rules

1. The device opens the TCP connection. The server never connects to the device
   (the device is behind carrier-grade NAT).
2. The server sends an ACK only after the reading is saved in the database.
3. The device waits 5 seconds for an ACK and tries up to 3 times.
4. A repeat of an already saved frame (same DEVICE, SEQ and content) is not saved
   again but is ACKed again (`DUP_IDENTICAL`).
5. Same DEVICE and SEQ with different content is a `CONFLICT`: logged, not saved,
   not ACKed.
6. Bad format or bad CRC: logged as `REJECT_<reason>`, not saved, not ACKed. There
   is no negative acknowledgement; the device simply times out and retries.
7. Unacknowledged messages wait in a 20-slot queue on the device. ALERT is sent
   before ERROR, and ERROR before DATA. When the queue is full, the oldest DATA
   is dropped.
8. The device sends HB after 60 seconds without other traffic. The server marks a
   device STALE after 180 seconds without a valid frame.
9. Frames carry no timestamp; the server records the time each frame arrives.

## Example exchange (real, 2026-10-09, Globe 2G GPRS)

```
device -> server   *FM,FM001,DATA,00538,41,NORMAL,6F31#
server -> device   *FM,FM001,ACK,00538,OK,F1B0#
```

## Open issues

- SEQ wraparound after 99999 conflicts with stored rows (see README).
- No authentication or encryption.
- No timestamp in the frame, so readings queued during an outage get the time
  they arrived, not the time they were measured.
