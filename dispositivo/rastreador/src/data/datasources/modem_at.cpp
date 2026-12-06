#include "modem_at.h"

#include "../../core/config/app_config.h"

String flattenAtResponse(String resp) {
  resp.replace("\r", " ");
  resp.replace("\n", " | ");
  return resp;
}

void ModemAt::setupPins() {
#ifdef BOARD_POWERON_PIN
  pinMode(BOARD_POWERON_PIN, OUTPUT);
  digitalWrite(BOARD_POWERON_PIN, HIGH);
#endif
  pinMode(MODEM_RESET_PIN, OUTPUT);
  pinMode(BOARD_PWRKEY_PIN, OUTPUT);
  pinMode(MODEM_DTR_PIN, OUTPUT);
  digitalWrite(MODEM_DTR_PIN, LOW);
}

void ModemAt::idle() {
  if (idleHook_) idleHook_();
  yield();
}

void ModemAt::flush() {
  String pending;
  while (at_.available()) pending += static_cast<char>(at_.read());
  if (urcSink_ && pending.length()) urcSink_(pending);
}

void ModemAt::drainInto(String& resp) {
  while (at_.available()) resp += static_cast<char>(at_.read());
}

bool ModemAt::waitFor(String& resp, uint32_t timeoutMs, const String& needle1, const String& needle2) {
  unsigned long start = millis();
  resp = "";
  while (millis() - start < timeoutMs) {
    while (at_.available()) {
      resp += static_cast<char>(at_.read());
      if (needle1.length() && resp.indexOf(needle1) >= 0) return true;
      if (needle2.length() && resp.indexOf(needle2) >= 0) return true;
    }
    idle();
  }
  return false;
}

bool ModemAt::sendExpectLogged(const String& cmd, const String& shownCmd, const String& expect1, uint32_t timeoutMs,
                               String* fullResp, const String& expect2) {
  flush();
  log_.info("Sending AT: " + shownCmd);
  at_.println(cmd);

  String resp;
  bool ok = waitFor(resp, timeoutMs, expect1, expect2);

  // The modem echoes commands: a masked command (e.g. with the MQTT password)
  // must not reappear in the answer that is logged or handed to the caller.
  if (shownCmd != cmd) resp.replace(cmd, shownCmd);
  if (urcSink_ && resp.length()) urcSink_(resp);

  String logResp = flattenAtResponse(resp);
  if (logResp.length()) {
    log_.info(shownCmd + " => " + logResp);
  } else {
    log_.warn("No visible answer to " + shownCmd);
  }

  if (fullResp) *fullResp = resp;
  return ok;
}

bool ModemAt::sendRaw(const String& data, uint32_t timeoutMs, String* fullResp) {
  log_.info("Sending payload of " + String(data.length()) + " bytes");
  write(data.c_str(), data.length());

  String resp;
  bool ok = waitFor(resp, timeoutMs, "OK", "ERROR");
  if (urcSink_ && resp.length()) urcSink_(resp);
  String logResp = flattenAtResponse(resp);
  if (logResp.length()) log_.info("Payload => " + logResp);

  if (fullResp) *fullResp = resp;
  return ok;
}

uint32_t ModemAt::autoBaud() {
  static const uint32_t rates[] = {115200, 9600, 57600, 38400, 19200, 74400, 74880,
                                   230400, 460800, 2400, 4800, 14400, 28800};

  for (uint8_t i = 0; i < sizeof(rates) / sizeof(rates[0]); i++) {
    uint32_t rate = rates[i];
    log_.info("Trying baud rate " + String(rate));
    at_.updateBaudRate(rate);
    delay(10);

    for (int j = 0; j < 10; j++) {
      flush();
      at_.print("AT\r\n");
      String input;
      waitFor(input, 800, "OK", "ERROR");
      if (input.indexOf("OK") >= 0) {
        log_.ok("Modem answered at " + String(rate));
        log_.info("AT answer: " + flattenAtResponse(input));
        return rate;
      }
    }
  }

  at_.updateBaudRate(115200);
  return 0;
}

bool ModemAt::powerOn() {
  log_.step("MODEM STARTUP");

  // Large receptions (a setup with a certificate is ~2 KB) can arrive while the
  // loop is busy (e.g. sending an SMS): the 256-byte default buffer would overflow.
  at_.setRxBufferSize(cfg::kModemRxBufferBytes);
  at_.begin(115200, SERIAL_8N1, MODEM_RX_PIN, MODEM_TX_PIN);
  log_.info("SerialAT started");

  digitalWrite(MODEM_RESET_PIN, !MODEM_RESET_LEVEL);
  delay(100);
  digitalWrite(MODEM_RESET_PIN, MODEM_RESET_LEVEL);
  delay(2600);
  digitalWrite(MODEM_RESET_PIN, !MODEM_RESET_LEVEL);

  digitalWrite(BOARD_PWRKEY_PIN, LOW);
  delay(100);
  digitalWrite(BOARD_PWRKEY_PIN, HIGH);
  delay(100);
  digitalWrite(BOARD_PWRKEY_PIN, LOW);

  delay(1500);

  uint32_t foundBaud = autoBaud();
  if (!foundBaud) {
    log_.err("AutoBaud failed");
    return false;
  }

  log_.ok("AutoBaud done at " + String(foundBaud));
  delay(500);

  String modemInfo = gsm_.getModemInfo();
  if (modemInfo.length() > 0) {
    log_.info("Modem info: " + modemInfo);
  } else {
    log_.warn("Could not read getModemInfo()");
  }
  return true;
}
