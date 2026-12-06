#include "wifi_mqtt_transport.h"

#include "../../core/config/app_config.h"
#include "../../core/config/root_ca.h"

void WifiMqttTransport::prepare() {
  log_.step("WIFI MQTT CLIENT SETUP");
  if (settings_.mqttTls) {
    // Certificate from the app, or the built-in bundle of the main providers.
    tls_.setCACert(settings_.mqttCa.length() ? settings_.mqttCa.c_str() : kRootCa);
    client_.setClient(tls_);
  } else {
    client_.setClient(plain_);  // private network broker without TLS
  }
  client_.setServer(settings_.mqttHost.c_str(), settings_.mqttPort);
  client_.setBufferSize(cfg::kMaxMqttMessageBytes);  // a setup with a certificate exceeds the default
  client_.setCallback([this](char* topic, byte* payload, unsigned int length) {
    String payloadStr;
    for (unsigned int i = 0; i < length; i++) payloadStr += (char)payload[i];
    if (handler_) handler_(String(topic), payloadStr);
  });
  log_.info("Wi-Fi broker: " + settings_.mqttHost + ":" + String(settings_.mqttPort) + (settings_.mqttTls ? " (TLS)" : " (no TLS)"));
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

  const MqttSession session = session_ ? session_() : MqttSession();
  const String& clientId = session.clientId;
  int attempts = 0;
  while (!client_.connected() && attempts < cfg::kMqttConnectAttempts) {
    attempts++;

    if (priority_.isActive()) {
      log_.warn("Wi-Fi MQTT reconnection loop paused by a priority message");
      return false;
    }

    log_.info("Wi-Fi MQTT attempt " + String(attempts) + "/" + String(cfg::kMqttConnectAttempts));
    log_.info("ClientID: " + clientId);

    bool connected = session.willTopic.length()
                         ? client_.connect(clientId.c_str(), settings_.mqttUser.c_str(), settings_.mqttPass.c_str(), session.willTopic.c_str(),
                                           1, true, session.willPayload.c_str())
                         : client_.connect(clientId.c_str(), settings_.mqttUser.c_str(), settings_.mqttPass.c_str());
    if (connected) {
      log_.ok("Wi-Fi MQTT connected");
      bool pubOk = true;
      for (const auto& p : session.onConnect) pubOk = client_.publish(p.topic.c_str(), p.payload.c_str(), p.retained) && pubOk;
      bool subOk = true;
      for (const auto& t : session.subscriptions) subOk = client_.subscribe(t.c_str(), 1) && subOk;
      if (pubOk) log_.ok("Presence published (info + online)");
      else log_.err("Failed to publish the presence messages");
      if (subOk) log_.ok("Topic subscription done");
      else log_.err("Failed to subscribe to a topic");
      return true;
    }

    log_.err("Wi-Fi MQTT failed. rc=" + String(client_.state()));
    delay(1500);
  }

  log_.err("Could not connect to MQTT over Wi-Fi");
  return false;
}

bool WifiMqttTransport::publish(const String& topic, const String& payload, bool retained) {
  bool ok = client_.publish(topic.c_str(), payload.c_str(), retained);
  if (ok) log_.ok("Message published over Wi-Fi");
  else log_.err("Publish over Wi-Fi failed");
  return ok;
}

void WifiMqttTransport::stop() {
  if (client_.connected()) client_.disconnect();
}
