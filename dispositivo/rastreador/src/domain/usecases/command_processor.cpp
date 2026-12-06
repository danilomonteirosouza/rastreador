#include "command_processor.h"

#include "../../core/config/app_config.h"

String CommandProcessor::buildAck(const String& command, const String& status, const String& detail) const {
  String payload = "{";
  payload += "\"type\":\"ack\",";
  payload += "\"id\":\"" + topics_.id + "\",";
  payload += "\"cmd\":\"" + command + "\",";
  payload += "\"status\":\"" + status + "\",";
  payload += "\"detail\":\"" + detail + "\",";
  payload += "\"network\":\"" + String(state_.shortName()) + "\",";
  payload += "\"millis\":" + String(millis());
  payload += "}";
  return payload;
}

namespace {

String jsonEscape(const String& value) {
  String out;
  for (unsigned int i = 0; i < value.length(); i++) {
    char ch = value[i];
    if (ch == '"' || ch == '\\') out += '\\';
    if (static_cast<unsigned char>(ch) >= 0x20) out += ch;  // keeps UTF-8, drops control chars
  }
  return out;
}

String jsonString(const String& value) { return "\"" + jsonEscape(value) + "\""; }

String linkJson(const LinkStatus& s, bool cellular) {
  String json = "{";
  json += "\"connected\":" + String(s.connected ? "true" : "false") + ",";
  json += "\"name\":" + jsonString(s.name) + ",";
  if (cellular) {
    json += "\"mcc_mnc\":" + jsonString(s.code) + ",";
    json += "\"apn\":" + jsonString(s.apn) + ",";
    json += "\"operator\":" + jsonString(s.operatorName) + ",";
    json += "\"registration\":" + jsonString(s.registration) + ",";
  }
  json += "\"attempt\":" + jsonString(s.attempt) + ",";
  json += "\"detail\":" + jsonString(s.detail) + ",";
  json += "\"signal_dbm\":" + (s.hasSignal ? String(s.signalDbm) : String("null")) + ",";
  json += "\"ip\":" + jsonString(s.ip);
  json += "}";
  return json;
}

}  // namespace

String CommandProcessor::buildNetworkStatus() {
  LinkStatus cell = cellular_.status();
  LinkStatus wifi = wifi_.status();

  // One-line answer: what was detected, which APN, did it connect, which network is in use.
  String summary = "4G " + (cell.name.length() ? cell.name : String("-"));
  if (cell.apn.length()) summary += " (APN " + cell.apn + ")";
  summary += ": " + cell.attempt;
  if (cell.detail.length()) summary += " - " + cell.detail;
  summary += ". In use: ";
  if (state_.usingGsm) {
    summary += "4G";
  } else if (state_.usingWifi) {
    summary += "Wi-Fi '" + wifi.name + "'";
  } else {
    summary += "none";
  }

  String json = "{";
  json += "\"type\":\"network_status\",";
  json += "\"id\":\"" + topics_.id + "\",";
  json += "\"active\":\"" + String(state_.shortName()) + "\",";
  json += "\"summary\":" + jsonString(summary) + ",";
  json += "\"cellular\":" + linkJson(cell, true) + ",";
  json += "\"wifi\":" + linkJson(wifi, false) + ",";
  if (alertsStatus_) json += "\"alerts\":" + alertsStatus_() + ",";
  if (setupStatus_) json += "\"setup\":" + setupStatus_() + ",";
  if (outputStatus_) json += "\"io\":" + outputStatus_() + ",";
  json += "\"millis\":" + String(millis());
  json += "}";
  return json;
}

void CommandProcessor::handle(const String& topic, const String& payload) {
  log_.tagged("[MQTT]", "Message received on topic [" + topic + "]: " + payload);

  priority_.activate();
  log_.warn("MQTT message got top priority");

  bool recognized = true;
  String detail = "executed";

  // Command names are protocol values (kept as published by the app/clients).
  String outputDetail;
  if (outputs_ && outputs_(payload, outputDetail)) {
    detail = outputDetail;
  } else if (payload == "statusRede") {
    String report = buildNetworkStatus();
    log_.info("Network status: " + report);
    bool sent = publish_ && publish_(topics_.net, report);
    detail = sent ? "network status published" : "network status not published";
    log_.ok("Command applied: network status");
  } else if (payload == "testeSms") {
    if (testSms_) testSms_();
    detail = "test SMS queued";
    log_.ok("Command applied: test SMS queued");
  } else {
    recognized = false;
    detail = "unknown command";
    log_.warn("Command received, but no action is registered");
  }

  String ack = buildAck(payload, recognized ? "ok" : "ignored", detail);
  log_.info("MQTT ACK: " + ack);
  if (publish_) publish_(topics_.ack, ack);
}
