// G1 SIM900A automated test (ESP32 + SIM900A)
// Runs: sync -> SIM -> signal -> 2G registration -> operator -> GPRS attach -> SMS
// Then prints a G1 summary and switches to manual passthrough.
// Serial Monitor: 115200 baud, "Both NL & CR".
// Passthrough keys: ~ = Ctrl+Z (send SMS), ` = ESC (cancel)

#include <Arduino.h>

#define SIM_RX 16   // ESP32 RX2  <- SIM900A 3VT/TXD
#define SIM_TX 17   // ESP32 TX2  -> SIM900A 3VR/RXD

const char*    SMS_NUMBER       = "+63XXXXXXXXXX";  // test phone number; do not commit real numbers
const bool     SEND_SMS         = true;
const uint32_t BOOT_WAIT_MS     = 8000;     // let modem boot after power-up
const uint32_t CREG_TIMEOUT_MS  = 180000;   // 3 min max waiting for registration
const uint32_t CREG_POLL_MS     = 10000;

bool powerWarn = false;

// ---------- helpers ----------
void checkPowerWarnings(const String& s) {
  if (s.indexOf("POWER DOWN") >= 0 || s.indexOf("UNDER-VOLTAGE") >= 0 ||
      s.indexOf("OVER-VOLTAGE") >= 0 || s.indexOf("RDY") >= 0) {
    // RDY mid-test usually means the modem rebooted (brownout)
    powerWarn = true;
  }
}

String waitFor(const char* expect, uint32_t timeoutMs) {
  String resp;
  uint32_t t0 = millis();
  while (millis() - t0 < timeoutMs) {
    while (Serial2.available()) resp += (char)Serial2.read();
    if (resp.indexOf(expect) >= 0 || resp.indexOf("ERROR") >= 0) {
      delay(100);
      while (Serial2.available()) resp += (char)Serial2.read();
      break;
    }
    delay(10);
  }
  resp.trim();
  checkPowerWarnings(resp);
  return resp;
}

String sendAT(const String& cmd, uint32_t timeoutMs, const char* expect = "OK") {
  while (Serial2.available()) Serial2.read();
  Serial.print(">> "); Serial.println(cmd);
  Serial2.print(cmd); Serial2.print("\r\n");
  String resp = waitFor(expect, timeoutMs);
  Serial.print("<< "); Serial.println(resp.length() ? resp : "(no response)");
  return resp;
}

int parseIntAfter(const String& s, const char* tag, char sep = 0) {
  int i = s.indexOf(tag);
  if (i < 0) return -1;
  i += strlen(tag);
  if (sep) {
    int j = s.indexOf(sep, i);
    if (j < 0) return -1;
    i = j + 1;
  }
  return s.substring(i).toInt();
}

long syncedBaud = 0;
bool syncModem() {
  const long bauds[] = {9600, 115200, 57600, 38400, 19200};
  for (long b : bauds) {
    Serial2.end();
    Serial2.begin(b, SERIAL_8N1, SIM_RX, SIM_TX);
    delay(100);
    Serial.printf("-- trying %ld baud\n", b);
    for (int k = 0; k < 5; k++) {
      if (sendAT("AT", 600).indexOf("OK") >= 0) { syncedBaud = b; return true; }
    }
  }
  return false;
}

// ---------- results ----------
bool   rSync = false, rSim = false, rGprs = false;
int    rCsq = -1, rCreg = -1;
uint32_t rCregSecs = 0;
String rOper = "-";
String rSms = "SKIPPED";

void printSummary() {
  Serial.println();
  Serial.println("========== G1 SUMMARY ==========");
  Serial.printf("Modem sync   : %s", rSync ? "PASS" : "FAIL");
  if (rSync) Serial.printf(" (%ld baud)", syncedBaud);
  Serial.println();
  Serial.printf("SIM          : %s\n", rSim ? "PASS (READY)" : "FAIL");
  if (rCsq >= 0) {
    int dbm = (rCsq == 99) ? 0 : -113 + 2 * rCsq;
    Serial.printf("Signal CSQ   : %d", rCsq);
    if (rCsq != 99) Serial.printf(" (%d dBm)", dbm);
    Serial.printf(" %s\n", (rCsq >= 10 && rCsq != 99) ? "PASS" : "FAIL");
  } else Serial.println("Signal CSQ   : not read");
  const char* cregTxt[] = {"0 not searching", "1 home", "2 searching", "3 denied", "4 unknown", "5 roaming"};
  Serial.printf("Registration : %s %s",
                (rCreg >= 0 && rCreg <= 5) ? cregTxt[rCreg] : "not read",
                (rCreg == 1 || rCreg == 5) ? "PASS" : "FAIL");
  if (rCreg == 1 || rCreg == 5) Serial.printf(" (after %lu s)", (unsigned long)rCregSecs);
  Serial.println();
  Serial.printf("Operator     : %s\n", rOper.c_str());
  Serial.printf("GPRS attach  : %s\n", rGprs ? "PASS" : "FAIL/not tested");
  Serial.printf("SMS          : %s\n", rSms.c_str());
  Serial.printf("Power warn   : %s\n", powerWarn ? "YES - modem rebooted/undervoltage, fix supply" : "none");

  String decision;
  if (!rSync)                               decision = "CHECK WIRING/POWER (no AT response)";
  else if (powerWarn)                       decision = "FIX POWER FIRST, then re-run";
  else if (!rSim)                           decision = "FIX SIM (PIN lock / not seated)";
  else if ((rCreg == 1 || rCreg == 5) && rCsq >= 10 && rCsq != 99) decision = "GO -> Day 2 (GPRS/TCP/FMP)";
  else if (rCsq == 99 || rCsq < 10)         decision = "STOP? weak/no signal: try outside / other antenna, then re-run";
  else                                      decision = "STOP? no 2G service: try Smart/TNT SIM, then re-run";
  Serial.printf("G1 DECISION  : %s\n", decision.c_str());
  Serial.println("================================");
}

// ---------- test ----------
void runG1() {
  Serial.printf("Waiting %lu s for modem boot...\n", (unsigned long)(BOOT_WAIT_MS / 1000));
  delay(BOOT_WAIT_MS);

  rSync = syncModem();
  if (!rSync) return;

  sendAT("ATE0", 1000);          // echo off
  sendAT("ATI", 1000);
  sendAT("AT+CMEE=2", 1000);     // verbose errors

  String r = sendAT("AT+CPIN?", 5000);
  rSim = r.indexOf("READY") >= 0;
  if (!rSim) return;

  r = sendAT("AT+CSQ", 2000);
  rCsq = parseIntAfter(r, "+CSQ:");

  uint32_t t0 = millis();
  while (millis() - t0 < CREG_TIMEOUT_MS) {
    r = sendAT("AT+CREG?", 2000);
    rCreg = parseIntAfter(r, "+CREG:", ',');
    if (rCreg == 1 || rCreg == 5) { rCregSecs = (millis() - t0) / 1000; break; }
    if (rCreg == 3) break;       // denied: no point waiting
    Serial.printf("   not registered yet (%lu s)\n", (unsigned long)((millis() - t0) / 1000));
    delay(CREG_POLL_MS);
  }

  r = sendAT("AT+CSQ", 2000);    // re-read signal after registration attempt
  rCsq = parseIntAfter(r, "+CSQ:");

  r = sendAT("AT+COPS?", 5000);
  int q1 = r.indexOf('"'), q2 = r.indexOf('"', q1 + 1);
  if (q1 >= 0 && q2 > q1) rOper = r.substring(q1 + 1, q2);

  if (!(rCreg == 1 || rCreg == 5)) return;

  r = sendAT("AT+CGATT?", 5000);
  rGprs = parseIntAfter(r, "+CGATT:") == 1;

  if (SEND_SMS) {
    sendAT("AT+CMGF=1", 2000);
    sendAT("AT+CSCS=\"GSM\"", 2000);
    r = sendAT(String("AT+CMGS=\"") + SMS_NUMBER + "\"", 5000, ">");
    if (r.indexOf('>') >= 0) {
      Serial.println(">> (text) FMP G1 TEST + Ctrl+Z");
      Serial2.print("FMP G1 TEST OK");
      Serial2.write(26);
      r = waitFor("+CMGS", 60000);
      Serial.print("<< "); Serial.println(r.length() ? r : "(no response)");
      if (r.indexOf("+CMGS") >= 0)      rSms = "PASS (check phone)";
      else if (r.indexOf("ERROR") >= 0) rSms = "FAIL: " + r;
      else                              rSms = "FAIL: timeout";
    } else {
      Serial2.write(27);  // cancel just in case
      rSms = "FAIL: no '>' prompt";
    }
  }
}

void setup() {
  Serial.begin(115200);
  delay(500);
  Serial.println("\n=== G1 SIM900A automated test ===");
  Serial2.begin(9600, SERIAL_8N1, SIM_RX, SIM_TX);
  runG1();
  printSummary();
  Serial.println("Passthrough mode. ~ = Ctrl+Z, ` = ESC. Press ESP32 EN to re-run test.");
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
