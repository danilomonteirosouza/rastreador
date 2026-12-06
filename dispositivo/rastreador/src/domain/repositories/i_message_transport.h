// Contract: message transport to the broker (MQTT through the modem or Wi-Fi).
#pragma once

#include <Arduino.h>

#include <functional>

#include "../entities/mqtt_session.h"

/// Receives every message arriving on the subscribed topic.
using MessageHandler = std::function<void(const String& topic, const String& payload)>;

class IMessageTransport {
 public:
  virtual ~IMessageTransport() = default;
  /// Prepares the client for the active interface (does not connect).
  virtual void prepare() = 0;
  /// Connects with the session (client id, last will), publishes its
  /// on-connect messages and subscribes to its topics.
  virtual bool connect() = 0;
  virtual bool isConnected() = 0;
  virtual bool publish(const String& topic, const String& payload, bool retained) = 0;
  virtual void setSessionProvider(SessionProvider provider) = 0;
  virtual void stop() = 0;
  /// Periodic service (keep-alive and reception), called from the loop.
  virtual void loop() = 0;
  virtual void setMessageHandler(MessageHandler handler) = 0;
};
