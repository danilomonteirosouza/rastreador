#include "command_processor.h"

#include "../config/app_config.h"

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
  log_.tagged("[MQTT]", "Mensagem recebida no tópico [" + topic + "]: " + payload);

  priority_.activate();
  log_.warn("Mensagem MQTT recebeu prioridade máxima");

  bool recognized = true;
  String detail = "executado";

  if (payload == "ligarMotor") {
    actuator_.motorOn();
    log_.ok("Comando aplicado: motor ligado");
  } else if (payload == "desligarMotor") {
    actuator_.motorOff();
    log_.ok("Comando aplicado: motor desligado");
  } else if (payload == "ligarLed") {
    actuator_.ledOn();
    log_.ok("Comando aplicado: LED externo ligado");
  } else if (payload == "desligarLed") {
    actuator_.ledOff();
    log_.ok("Comando aplicado: LED externo desligado");
  } else {
    recognized = false;
    detail = "comando nao cadastrado";
    log_.warn("Comando recebido, mas sem ação cadastrada");
  }

  String ack = buildAck(payload, recognized ? "ok" : "ignored", detail);
  log_.info("ACK MQTT: " + ack);
  if (publish_) publish_(cfg::kTopicAck, ack);
}
