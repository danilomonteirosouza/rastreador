#include "modem_sms_sender.h"

bool ModemSmsSender::canSend(String& reason) {
  if (sim_.status() != SimMonitor::kReady) {
    reason = "SIM not ready";
    return false;
  }
  int reg = modem_.gsm().getRegistrationStatus();
  if (reg != 1 && reg != 5) {
    reason = "not registered on a cellular network";
    return false;
  }
  return true;
}

bool ModemSmsSender::send(const String& to, const String& text, String& error) {
  log_.step("SMS");
  if (!modem_.sendOk("AT+CMGF=1", 3000)) {  // text mode
    error = "AT+CMGF=1 refused";
    return false;
  }
  modem_.sendOk("AT+CSCS=\"GSM\"", 3000);
  if (!modem_.sendPrompt("AT+CMGS=\"" + to + "\"", 10000)) {
    error = "no prompt for AT+CMGS";
    modem_.write("\x1B", 1);  // ESC cancels a half-open message
    return false;
  }
  String resp;
  modem_.sendRaw(text + String(static_cast<char>(26)), 60000, &resp);  // Ctrl+Z sends
  if (resp.indexOf("+CMGS:") >= 0) return true;
  error = resp.indexOf("ERROR") >= 0 ? "modem answered ERROR (" + flattenAtResponse(resp) + ")"
                                     : "no confirmation from the network";
  return false;
}
