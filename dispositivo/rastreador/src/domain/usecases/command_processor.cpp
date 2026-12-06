#include "command_processor.h"

#include "../../core/config/app_config.h"

String CommandProcessor::buildAck(const String& command, const String& status, const String& detail) const {
  String payload = "{";
  payload += "\"type\":\"ack\",";
  payload += "\"cmd\":\"" + command + "\",";
  payload += "\"status\":\"" + status + "\",";
  payload += "\"detail\":\"" + detail + "\",";
  payload += "\"network\":\"" + String(state_.shortName()) + "\",";
  payload += "\"millis\":" + String(millis());
  payload += "}";
  return payload;
}

void CommandProcessor::handle(const String& topic, const String& payload) {
  log_.tagged("[MQTT]", "Message received on topic [" + topic + "]: " + payload);

  priority_.activate();
  log_.warn("MQTT message got top priority");

  bool recognized = true;
  String detail = "executed";

  // Command names are protocol values (kept as published by the app/clients).
  if (payload == "ligarMotor") {
    actuator_.motorOn();
    log_.ok("Command applied: motor on");
  } else if (payload == "desligarMotor") {
    actuator_.motorOff();
    log_.ok("Command applied: motor off");
  } else if (payload == "ligarLed") {
    actuator_.ledOn();
    log_.ok("Command applied: external LED on");
  } else if (payload == "desligarLed") {
    actuator_.ledOff();
    log_.ok("Command applied: external LED off");
  } else {
    recognized = false;
    detail = "unknown command";
    log_.warn("Command received, but no action is registered");
  }

  String ack = buildAck(payload, recognized ? "ok" : "ignored", detail);
  log_.info("MQTT ACK: " + ack);
  if (publish_) publish_(cfg::kTopicAck, ack);
}
