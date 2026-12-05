#include "wifi_mqtt_transport.h"

#include "../config/app_config.h"
#include "../config/root_ca.h"
#include "modem_mqtt_transport.h"  // deviceClientId()

void WifiMqttTransport::prepare() {
  log_.step("PREPARO DO CLIENTE MQTT WIFI");
  tls_.setCACert(kRootCa);
  client_.setClient(tls_);
  client_.setServer(cfg::kMqttServer, cfg::kMqttPort);
  client_.setCallback([this](char* topic, byte* payload, unsigned int length) {
    String payloadStr;
    for (unsigned int i = 0; i < length; i++) payloadStr += (char)payload[i];
    if (handler_) handler_(String(topic), payloadStr);
  });
  log_.info("Broker Wi-Fi: " + String(cfg::kMqttServer) + ":" + String(cfg::kMqttPort));
}

bool WifiMqttTransport::connect() {
  if (priority_.isActive()) {
    log_.warn("Reconexão MQTT Wi-Fi pausada por prioridade MQTT");
    return false;
  }

  log_.step("CONEXAO MQTT WIFI");

  if (!state_.usingWifi || !wifi_.isAssociated()) {
    log_.err("Wi-Fi indisponível para MQTT");
    return false;
  }

  const String clientId = deviceClientId();

  int attempts = 0;
  while (!client_.connected() && attempts < cfg::kMqttConnectAttempts) {
    attempts++;

    if (priority_.isActive()) {
      log_.warn("Laço de reconexão MQTT Wi-Fi pausado por mensagem prioritária");
      return false;
    }

    log_.info("Tentativa MQTT Wi-Fi " + String(attempts) + "/" + String(cfg::kMqttConnectAttempts));
    log_.info("ClientID: " + clientId);

    if (client_.connect(clientId.c_str(), cfg::kMqttUser, cfg::kMqttPassword)) {
      log_.ok("MQTT Wi-Fi conectado com sucesso");

      if (client_.publish(cfg::kTopicHello, cfg::kHelloMessage)) {
        log_.ok("Mensagem inicial publicada em firstAttemptConnection");
      } else {
        log_.err("Falha ao publicar mensagem inicial");
      }

      if (client_.subscribe(cfg::kTopicCommands)) {
        log_.ok("Inscrição no tópico realizada");
      } else {
        log_.err("Falha ao assinar o tópico");
      }
      return true;
    }

    log_.err("Falha MQTT Wi-Fi. rc=" + String(client_.state()));
    delay(1500);
  }

  log_.err("Não foi possível conectar no MQTT via Wi-Fi");
  return false;
}

bool WifiMqttTransport::publish(const String& topic, const String& payload) {
  payload.toCharArray(buffer_, sizeof(buffer_));
  bool ok = client_.publish(topic.c_str(), buffer_);
  if (ok) log_.ok("Mensagem publicada via Wi-Fi");
  else log_.err("Falha ao publicar via Wi-Fi");
  return ok;
}

void WifiMqttTransport::stop() {
  if (client_.connected()) client_.disconnect();
}
