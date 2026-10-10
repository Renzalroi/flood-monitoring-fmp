// G2 FMP-over-cellular automated test (ESP32 + SIM900A, Globe 2G GPRS)
// Brings up GPRS, opens TCP to the server, sends N FMP DATA frames,
// validates each ACK (device, seq, CRC), measures ACK latency, retries per FMP
// (5 s timeout, 3 attempts), then tests SMS WHILE the TCP session is open.
// Serial Monitor: 115200 baud, "Both NL & CR".
// After the test: passthrough (~ = Ctrl+Z, ` = ESC).

#include <Arduino.h>
#include <Preferences.h>

#define SIM_RX 16
#define SIM_TX 17

// ---------- CONFIG (edit these) ----------
const char*    HOST           = "your-tunnel-host.example";  // Pinggy host, no tcp://
const char*    PORT           = "00000";   // tunnel port
const char*    APNS[]         = {"internet.globe.com.ph", "http.globe.com.ph"}; // unverified, tried in order
const char*    DEVICE         = "FM001";
const uint32_t START_SEQ      = 538;    // must be > server last_seq; NVS keeps a higher value across resets
const int      N_FRAMES       = 10;
const uint32_t INTERVAL_MS    = 5000;   // gap between frames
const int      LEVEL_CM       = 41;
const char*    LEVEL_STATUS   = "NORMAL";
const uint32_t ACK_TIMEOUT_MS = 5000;   // FMP v0.1
const int      MAX_ATTEMPTS   = 3;      // FMP v0.1
const bool     SMS_TEST       = true;   // SMS with TCP still open (uses AT+CGSMS=1)
const char*    SMS_NUMBER     = "+63XXXXXXXXXX";  // test phone number; do not commit real numbers
const uint32_t BOOT_WAIT_MS   = 8000;
// -----------------------------------------

Preferences prefs;

// ---------- AT helpers ----------
String waitFor(const char* expect, uint32_t timeoutMs) {
  String resp;
  uint32_t t0 = millis();
  while (millis() - t0 < timeoutMs) {
    while (Serial2.available()) resp += (char)Serial2.read();
    if (resp.indexOf(expect) >= 0 || resp.indexOf("ERROR") >= 0 || resp.indexOf("FAIL") >= 0) {
      delay(150);
      while (Serial2.available()) resp += (char)Serial2.read();
      break;
    }
    delay(10);
  }
  resp.trim();
  return resp;
}

String sendAT(const String& cmd, uint32_t timeoutMs, const char* expect = "OK") {
  while (Serial2.available()) Serial2.read();
  Serial.print(">> "); Serial.println(cmd);
  Serial2.print(cmd); Serial2.print("\r\n");
  String r = waitFor(expect, timeoutMs);
  Serial.print("<< "); Serial.println(r.length() ? r : "(no response)");
  return r;
}

// ---------- FMP ----------
uint16_t crc16(const String& s) {                 // CRC-16/CCITT-FALSE
  uint16_t c = 0xFFFF;
  for (size_t i = 0; i < s.length(); i++) {
    c ^= (uint16_t)((uint8_t)s[i]) << 8;
    for (int k = 0; k < 8; k++) c = (c & 0x8000) ? (uint16_t)((c << 1) ^ 0x1021) : (uint16_t)(c << 1);
  }
  return c;
}
String hex4(uint16_t v) { char b[5]; snprintf(b, sizeof b, "%04X", v); return String(b); }
String pad5(uint32_t v) { char b[8]; snprintf(b, sizeof b, "%05lu", (unsigned long)v); return String(b); }

// covered = text between "*FM," and the comma before the CRC (fmp_proto.py)
String buildFrame(const String& covered) { return "*FM," + covered + "," + hex4(crc16(covered)) + "#"; }

bool validAck(const String& f, uint32_t seq) {
  if (!f.startsWith("*FM,") || !f.endsWith("#")) return false;
  int lc = f.lastIndexOf(',');
  if (lc < 4) return false;
  String covered = f.substring(4, lc);
  String crcTxt  = f.substring(lc + 1, f.length() - 1);
  if (hex4(crc16(covered)) != crcTxt) { Serial.println("   ACK CRC BAD"); return false; }
  String expect = String(DEVICE) + ",ACK," + pad5(seq) + ",";
  return covered.startsWith(expect);
}

// ---------- state / stats ----------
String usedApn = "-", deviceIp = "-";
int    csq = -1;
int    sent = 0, acked = 0, lost = 0, timeouts = 0, linkErrors = 0, reconnects = 0, extraAttempts = 0;
uint32_t latMin = UINT32_MAX, latMax = 0, latSum = 0;
uint32_t lats[64]; int nLat = 0;
String smsResult = "SKIPPED";
uint32_t nextSeq = 0;

// ---------- link ----------
bool connectTcp() {
  String r = sendAT(String("AT+CIPSTART=\"TCP\",\"") + HOST + "\",\"" + PORT + "\"", 30000, "CONNECT");
  return r.indexOf("CONNECT OK") >= 0 || r.indexOf("ALREADY CONNECT") >= 0;
}

bool bringUp() {
  for (const char* apn : APNS) {
    sendAT("AT+CIPSHUT", 8000, "SHUT OK");
    sendAT("AT+CIPMUX=0", 2000);
    if (sendAT(String("AT+CSTT=\"") + apn + "\"", 3000).indexOf("OK") < 0) continue;
    if (sendAT("AT+CIICR", 60000).indexOf("OK") < 0) continue;
    String ip = sendAT("AT+CIFSR", 5000, ".");
    if (ip.indexOf('.') < 0) continue;
    usedApn = apn; deviceIp = ip;
    if (connectTcp()) return true;
  }
  return false;
}

bool recover() {
  reconnects++;
  Serial.println("   link lost -> reconnecting");
  if (connectTcp()) return true;
  return bringUp();
}

// returns 1 = valid ACK, 0 = ACK timeout, -1 = link error
int sendOnce(const String& frame, uint32_t seq, uint32_t& latMs) {
  String r = sendAT("AT+CIPSEND", 5000, ">");
  if (r.indexOf('>') < 0) return -1;
  Serial.print(">> (frame) "); Serial.println(frame);
  Serial2.print(frame);
  Serial2.write(26);
  uint32_t t0 = millis();
  String buf;
  while (millis() - t0 < ACK_TIMEOUT_MS) {
    while (Serial2.available()) buf += (char)Serial2.read();
    if (buf.indexOf("SEND FAIL") >= 0 || buf.indexOf("CLOSED") >= 0 || buf.indexOf("\nERROR") >= 0) {
      Serial.print("<< "); Serial.println(buf);
      return -1;
    }
    int s = buf.indexOf("*FM,");
    if (s >= 0) {
      int e = buf.indexOf('#', s);
      if (e > s) {
        String f = buf.substring(s, e + 1);
        uint32_t t = millis() - t0;
        if (validAck(f, seq)) {
          latMs = t;
          buf.trim();
          Serial.print("<< "); Serial.println(buf);
          return 1;
        }
        Serial.print("   ignored frame: "); Serial.println(f);
        buf.remove(0, e + 1);
      }
    }
    delay(5);
  }
  buf.trim();
  Serial.print("<< "); Serial.println(buf.length() ? buf : "(no ACK)");
  return 0;
}

// ---------- test ----------
bool runG2() {
  Serial.printf("Waiting %lu s for modem boot...\n", (unsigned long)(BOOT_WAIT_MS / 1000));
  delay(BOOT_WAIT_MS);

  bool ok = false;
  for (int k = 0; k < 10 && !ok; k++) ok = sendAT("AT", 600).indexOf("OK") >= 0;
  if (!ok) { Serial.println("No AT response. Check wiring/power."); return false; }

  sendAT("ATE0", 1000);
  sendAT("AT+CMEE=2", 1000);
  String r = sendAT("AT+CSQ", 2000);
  int i = r.indexOf("+CSQ:"); if (i >= 0) csq = r.substring(i + 5).toInt();
  r = sendAT("AT+CREG?", 2000);
  if (r.indexOf(",1") < 0 && r.indexOf(",5") < 0) { Serial.println("Not registered on network."); return false; }
  sendAT("AT+CGSMS?", 2000);
  sendAT("AT+CGSMS=1", 2000);                      // SMS via circuit-switched (avoid "PS busy")

  if (!bringUp()) { Serial.println("GPRS/TCP bring-up failed."); return false; }

  prefs.begin("g2", false);
  uint32_t seq = max(START_SEQ, prefs.getUInt("seq", 0));

  for (int n = 0; n < N_FRAMES; n++) {
    String covered = String(DEVICE) + ",DATA," + pad5(seq) + "," + String(LEVEL_CM) + "," + LEVEL_STATUS;
    String frame = buildFrame(covered);
    sent++;
    bool done = false;
    for (int a = 1; a <= MAX_ATTEMPTS && !done; a++) {
      if (a > 1) extraAttempts++;
      uint32_t lat = 0;
      int res = sendOnce(frame, seq, lat);
      if (res == 1) {
        done = true; acked++;
        latMin = min(latMin, lat); latMax = max(latMax, lat); latSum += lat;
        if (nLat < 64) lats[nLat++] = lat;
        Serial.printf("   ACK seq %05lu in %lu ms (attempt %d)\n", (unsigned long)seq, (unsigned long)lat, a);
      } else if (res == 0) {
        timeouts++;
        Serial.printf("   ACK timeout seq %05lu (attempt %d)\n", (unsigned long)seq, a);
      } else {
        linkErrors++;
        if (!recover()) break;
      }
    }
    if (!done) { lost++; Serial.printf("   LOST seq %05lu\n", (unsigned long)seq); }
    seq++;
    prefs.putUInt("seq", seq);
    if (n < N_FRAMES - 1) delay(INTERVAL_MS);
  }
  nextSeq = seq;
  prefs.end();

  if (SMS_TEST) {
    Serial.println("-- SMS test with TCP session still open --");
    sendAT("AT+CIPSTATUS", 3000, "STATE");
    sendAT("AT+CMGF=1", 2000);
    sendAT("AT+CSCS=\"GSM\"", 2000);
    r = sendAT(String("AT+CMGS=\"") + SMS_NUMBER + "\"", 5000, ">");
    if (r.indexOf('>') >= 0) {
      Serial2.print("FMP G2 SMS WITH TCP OPEN");
      Serial2.write(26);
      r = waitFor("+CMGS", 60000);
      Serial.print("<< "); Serial.println(r.length() ? r : "(no response)");
      if (r.indexOf("+CMGS") >= 0)      smsResult = "PASS (check phone)";
      else if (r.indexOf("ERROR") >= 0) smsResult = "FAIL: " + r;
      else                              smsResult = "FAIL: timeout";
    } else {
      Serial2.write(27);
      smsResult = "FAIL: no '>' prompt";
    }
  }
  return true;
}

void printSummary(bool ran) {
  Serial.println();
  Serial.println("========== G2 SUMMARY ==========");
  Serial.printf("CSQ          : %d", csq);
  if (csq >= 0 && csq != 99) Serial.printf(" (%d dBm)", -113 + 2 * csq);
  Serial.println();
  Serial.printf("APN          : %s\n", usedApn.c_str());
  Serial.printf("Device IP    : %s\n", deviceIp.c_str());
  Serial.printf("Server       : %s:%s\n", HOST, PORT);
  if (!ran) { Serial.println("G2 DECISION  : FAIL before sending (see log above)"); Serial.println("================================"); return; }
  Serial.printf("Frames       : %d sent, %d ACKed, %d lost\n", sent, acked, lost);
  Serial.printf("Extra tries  : %d (ACK timeouts %d, link errors %d, reconnects %d)\n",
                extraAttempts, timeouts, linkErrors, reconnects);
  if (acked > 0) {
    Serial.printf("ACK latency  : min %lu / avg %lu / max %lu ms  (Ctrl+Z -> valid ACK)\n",
                  (unsigned long)latMin, (unsigned long)(latSum / acked), (unsigned long)latMax);
    Serial.print("Latencies ms : ");
    for (int k = 0; k < nLat; k++) { Serial.print(lats[k]); Serial.print(k < nLat - 1 ? ", " : "\n"); }
  }
  Serial.printf("SMS (TCP open, CGSMS=1): %s\n", smsResult.c_str());
  Serial.printf("Next seq     : %05lu (saved in NVS)\n", (unsigned long)nextSeq);
  const char* d = (acked == sent && sent > 0) ? "PASS -> FMP over 2G GPRS verified"
                : (acked > 0)                 ? "PARTIAL -> check timeouts/link errors"
                                              : "FAIL -> no ACKs";
  Serial.printf("G2 DECISION  : %s\n", d);
  Serial.println("================================");
}

void setup() {
  Serial.begin(115200);
  delay(500);
  Serial.println("\n=== G2 FMP over cellular test ===");
  Serial2.begin(9600, SERIAL_8N1, SIM_RX, SIM_TX);
  bool ran = runG2();
  printSummary(ran);
  Serial.println("Passthrough mode. ~ = Ctrl+Z, ` = ESC. Press EN to re-run (seq continues from NVS).");
}

void loop() {
  while (Serial.available()) {
    char c = Serial.read();
    if (c == '~')      Serial2.write(26);
    else if (c == '`') Serial2.write(27);
    else               Serial2.write(c);
  }
  while (Serial2.available()) Serial.write(Serial2.read());
}
