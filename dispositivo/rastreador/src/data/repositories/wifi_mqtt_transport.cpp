#include "wifi_mqtt_transport.h"

#include "../../core/config/app_config.h"
#include "../../core/config/root_ca.h"
#include "modem_mqtt_transport.h"  // deviceClientId()

void WifiMqttTransport::prepare() {
  log_.step("WIFI MQTT CLIENT SETUP");
  tls_.setCACert(kRootCa);
  client_.setClient(tls_);
  client_.setServer(cfg::kMqttServer, cfg::kMqttPort);
  client_.setCallback([this](char* topic, byte* payload, unsigned int length) {
    String payloadStr;
    for (unsigned int i = 0; i < length; i++) payloadStr += (char)payload[i];
    if (handler_) handler_(String(topic), payloadStr);
  });
  log_.info("Wi-Fi broker: " + String(cfg::kMqttServer) + ":" + String(cfg::kMqttPort));
}

bool WifiMqttTransport::connect() {
  if (priority_.isActive()) {
    log_.warn("Wi-Fi MQTT reconnection paused by MQTT priority");
    return false;
  }

  log_.step("WIFI MQTT CONNECTION");

  if (!state_.usingWifi || !wifi_.isAssociated()) {
    log_.err("Wi-Fi unavailable for MQTT");
    return false;
  }

  const String clientId = deviceClientId();
  int attempts = 0;
  while (!client_.connected() && attempts < cfg::kMqttConnectAttempts) {
    attempts++;

    if (priority_.isActive()) {
      log_.warn("Wi-Fi MQTT reconnection loop paused by a priority message");
      return false;
    }

    log_.info("Wi-Fi MQTT attempt " + String(attempts) + "/" + String(cfg::kMqttConnectAttempts));
    log_.info("ClientID: " + clientId);

    if (client_.connect(clientId.c_str(), cfg::kMqttUser, cfg::kMqttPassword)) {
      log_.ok("Wi-Fi MQTT connected");
      if (client_.publish(cfg::kTopicHello, cfg::kHelloMessage)) {
        log_.ok("Hello message published to firstAttemptConnection");
      } else {
        log_.err("Failed to publish the hello message");
      }
      if (client_.subscribe(cfg::kTopicCommands) && client_.subscribe(cfg::kTopicConfig) &&
          client_.subscribe(cfg::kTopicSms)) {
        log_.ok("Topic subscription done");
      } else {
        log_.err("Failed to subscribe to the topic");
      }
      return true;
    }

    log_.err("Wi-Fi MQTT failed. rc=" + String(client_.state()));
    delay(1500);
  }

  log_.err("Could not connect to MQTT over Wi-Fi");
  return false;
}

bool WifiMqttTransport::publish(const String& topic, const String& payload) {
  payload.toCharArray(buffer_, sizeof(buffer_));
  bool ok = client_.publish(topic.c_str(), buffer_);
  if (ok) log_.ok("Message published over Wi-Fi");
  else log_.err("Publish over Wi-Fi failed");
  return ok;
}

void WifiMqttTransport::stop() {
  if (client_.connected()) client_.disconnect();
}
