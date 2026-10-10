# GSM-Based Flood Monitoring System (FMP)

Capstone project, BSIT (Cisco Networking), Manuel S. Enverga University Foundation.
Researchers: Bansagales, Mark; Hutalla, John Angelo; Sta. Ana, Renz Alroi.
Adviser: Engr. Roselyn A. Maaño.

A single ESP32 node measures water level with a JSN-SR04T ultrasonic sensor and
sends each reading through a SIM900A GSM/GPRS module to a monitoring server. The
main contribution is the **Flood Monitoring Protocol (FMP)**, a small text
protocol over TCP with sequence numbers, a CRC-16 checksum, acknowledgements,
duplicate detection, and alert priority. See [docs/PROTOCOL.md](docs/PROTOCOL.md).

![Concept map](docs/figures/concept-map.png)

## Status (as of 2026-10-10)

| Part | Status |
|---|---|
| FMP protocol (`server/fmp_proto.py`) | Working; self-test and unit tests pass |
| FMP server (`server/fmp_server.py`) | Working; ACK only after the database commit |
| SIM900A on Globe 2G | Registered, GPRS attached (G1 PASS, 2026-10-09) |
| FMP over GPRS | 16/16 test frames ACKed on the first try (G2 PASS, 2026-10-09) |
| ESP32 main firmware on SIM900A | **Not yet ported** (works over Wi-Fi) |
| Dashboard, simulator | Exist; **not yet added to this repo** |
| Sensor calibration | Not done |

Full results: [evidence/2026-10-09/TEST-LOG.md](evidence/2026-10-09/TEST-LOG.md).

## Folder layout

```
server/       FMP protocol module and TCP server (Python 3, standard library only)
firmware/     ESP32 sketches; tests/ holds the G1 and G2 SIM900A test sketches
tests/        automated tests for the protocol and server
docs/         protocol specification, figures, manuscript
evidence/     dated test logs and screenshots
```

## Run the server

Requires Python 3.8 or later. No packages to install.

```
cd server
python fmp_server.py serve --port 5100 --devices FM001
```

You should see `FMP server listening on 127.0.0.1:5100`. Leave this window open.
To make it reachable from the cellular network during tests, start a TCP tunnel
to `localhost:5100` (Pinggy) in a second window.

## Run the tests

From the repository folder:

```
python -m unittest discover -s tests -v
```

Every test should end with `ok`. The tests check the CRC, the real frames from
the 2026-10-09 test, the stream deframer, and the server's ACK, duplicate,
conflict, outage-replay, and sequence-wraparound behaviour.

## Known limitations

- No device authentication or encryption yet. Do not expose the server to the
  internet without a tunnel or firewall.
- Sequence numbers are 5 digits. After 99999 the device wraps to 00000, which the
  server rejects as a conflict (see `tests/test_fmp.py`, wraparound test).
- SIM900A depends on 2G, which NTC MC 003-09-2025 schedules for phase-out.
- Tests so far: one location, one prepaid Globe SIM, temporary tunnel.

## Rules for this repo

- Never commit phone numbers, SIM details, tunnel addresses, or passwords.
- Never commit the live database (`*.db` is ignored). Put dated evidence copies
  in `evidence/<date>/`.
- Keep the repository **private** until the adviser approves sharing it.
