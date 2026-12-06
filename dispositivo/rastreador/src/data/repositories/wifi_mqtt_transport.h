// MQTT over TLS through Wi-Fi (PubSubClient + WiFiClientSecure).
#pragma once

#include <PubSubClient.h>
#include <WiFiClientSecure.h>

#include "../../core/logging/logger.h"
#include "../../core/utils/priority_window.h"
#include "../../domain/entities/network_state.h"
#include "../../domain/repositories/i_message_transport.h"
#include "wifi_link.h"

class WifiMqttTransport : public IMessageTransport {
 public:
  WifiMqttTransport(WifiLink& wifi, NetworkState& state, PriorityWindow& priority, ILogger& log)
      : wifi_(wifi), state_(state), priority_(priority), log_(log) {}

  void prepare() override;
  bool connect() override;
  bool isConnected() override { return client_.connected(); }
  bool publish(const String& topic, const String& payload) override;
  void stop() override;
  void loop() override {
    if (client_.connected()) client_.loop();
  }
  void setMessageHandler(MessageHandler handler) override { handler_ = handler; }

 private:
  WifiLink& wifi_;
  NetworkState& state_;
  PriorityWindow& priority_;
  ILogger& log_;
  MessageHandler handler_;
  WiFiClientSecure tls_;
  PubSubClient client_;
  char buffer_[512];
};
