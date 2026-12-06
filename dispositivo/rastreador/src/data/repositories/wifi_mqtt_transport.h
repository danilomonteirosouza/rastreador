// MQTT through Wi-Fi (PubSubClient + WiFiClientSecure; plain TCP only when the
// app turns TLS off for a private network broker).
#pragma once

#include <PubSubClient.h>
#include <WiFiClient.h>
#include <WiFiClientSecure.h>

#include "../../core/logging/logger.h"
#include "../../core/utils/priority_window.h"
#include "../../domain/entities/network_state.h"
#include "../../domain/repositories/i_message_transport.h"
#include "wifi_link.h"

class WifiMqttTransport : public IMessageTransport {
 public:
  WifiMqttTransport(WifiLink& wifi, const DeviceSettings& settings, NetworkState& state, PriorityWindow& priority,
                    ILogger& log)
      : wifi_(wifi), settings_(settings), state_(state), priority_(priority), log_(log) {}

  void prepare() override;
  bool connect() override;
  bool isConnected() override { return client_.connected(); }
  bool publish(const String& topic, const String& payload, bool retained) override;
  void setSessionProvider(SessionProvider provider) override { session_ = provider; }
  void stop() override;
  void loop() override {
    if (client_.connected()) client_.loop();
  }
  void setMessageHandler(MessageHandler handler) override { handler_ = handler; }

 private:
  WifiLink& wifi_;
  const DeviceSettings& settings_;
  NetworkState& state_;
  PriorityWindow& priority_;
  ILogger& log_;
  MessageHandler handler_;
  SessionProvider session_;
  WiFiClientSecure tls_;
  WiFiClient plain_;
  PubSubClient client_;
};
