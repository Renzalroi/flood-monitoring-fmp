# Firmware

Arduino IDE 2.3.10, ESP32 Arduino core 3.3.12, board "ESP32 Dev Module".

| Folder | What it is |
|---|---|
| `esp32_fmp/` | **To add:** the main FMP firmware (currently Wi-Fi; SIM900A port pending) |
| `tests/g1_sim900a_test/` | G1: checks SIM, signal, registration, GPRS attach, SMS |
| `tests/g2_fmp_cellular_test/` | G2: sends FMP DATA frames over GPRS and measures ACK latency |

Wiring used in the tests: SIM900A TX to ESP32 GPIO16, SIM900A RX to GPIO17,
SIM900A powered from its own supply (up to about 2 A bursts) with a common
ground. Do not power the SIM900A from the ESP32 pins.

Before uploading a test sketch, set `SMS_NUMBER` (and `HOST` and `PORT` for G2)
at the top of the file. Do not commit the real values.

Serial Monitor: 115200 baud, "Both NL & CR". In passthrough mode, `~` sends
Ctrl+Z and `` ` `` sends ESC.
