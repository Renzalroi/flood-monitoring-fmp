# Test log, 2026-10-09 (Friday evening)

Setup: ESP32 DevKit + SIM900A, prepaid Globe SIM, laptop server
(`fmp_server.py`) reached through a free Pinggy TCP tunnel. Indoor test at the
researchers' location.

Add the screenshots from this session to this folder (Serial Monitor G1 and G2
summaries, Pinggy window, database query results).

## G1: cellular link check (sketch `firmware/tests/g1_sim900a_test`)

| Check | Result |
|---|---|
| AT response | OK at 9600 baud |
| SIM | `+CPIN: READY` |
| Signal | CSQ 18 to 22 (about -77 to -69 dBm) |
| Registration | `+CREG: 0,1`, operator GLOBE |
| GPRS attach | `+CGATT: 1` |
| SMS | First SMS (21:41) sent and received. Later attempts: `+CMS ERROR: PS busy` |

Decision: **PASS**.

## G2: FMP over GPRS (sketch `firmware/tests/g2_fmp_cellular_test`)

| Run | Interval | Frames | ACK on first try | ACK latency (ms) | Reconnects |
|---|---|---|---|---|---|
| 1 (22:20) | 5 s | 10 | 10 | 695 to 3140 | 0 |
| 2 (22:30) | 2 min | 4 | 4 | 650 to 795 | 0 |
| 3 (22:38) | 5 min | 2 | 2 | 690 to 830 | 0 |
| Total | | 16 | 16 (100%) | median about 775 | 0 |

Plus one frame (seq 537) sent by hand. Server database confirmed seq 537 to 553
stored, `last_seq` 553.

Latencies (ms): 3140, 760, 765, 695, 3080, 740, 855, 780, 800, 875, 650, 770, 760,
795, 690, 830. The two values near 3.1 s are not yet explained.

## Other findings

- Module IP addresses were 100.102.105.249, 100.91.170.52, 100.91.251.208 and
  100.102.49.227: all in 100.64.0.0/10 (carrier-grade NAT, RFC 6598). The tunnel
  saw the connection arrive from a public address.
- Two hand-typed frames with wrong CRCs (B725, 1F01) were logged as
  `REJECT_BAD_CRC`, not stored, not ACKed. Correct CRC span: text between `*FM,`
  and the comma before the CRC (E402).
- The server log shows TLS handshake bytes from unknown sources reaching the
  public tunnel, rejected as `REJECT_JUNK`.
- SMS failure cause: balance inquiry at 22:44 showed peso balance PHP 0.00 while a
  data promo (2 GB, until 2026-10-10 18:17) was active. GPRS used the promo; SMS
  needed peso load. To confirm after reloading.

## Still open

- Seq gaps from earlier Wi-Fi tests (312 to 317, 382 to 426) and a 76 s delivery
  gap. The server logs `SEQ_GAP` even when an ALERT is replayed before older DATA,
  so the gaps must be checked against the `messages` table before calling them
  losses.
