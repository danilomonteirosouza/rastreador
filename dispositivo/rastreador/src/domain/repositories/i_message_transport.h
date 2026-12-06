// Contract: message transport to the broker (MQTT through the modem or Wi-Fi).
#pragma once

#include <Arduino.h>

#include <functional>

/// Receives every message arriving on the subscribed topic.
using MessageHandler = std::function<void(const String& topic, const String& payload)>;

class IMessageTransport {
 public:
  virtual ~IMessageTransport() = default;
  /// Prepares the client for the active interface (does not connect).
  virtual void prepare() = 0;
  /// Connects, publishes the hello message and subscribes to the command topic.
  virtual bool connect() = 0;
  virtual bool isConnected() = 0;
  virtual bool publish(const String& topic, const String& payload) = 0;
  virtual void stop() = 0;
  /// Periodic service (keep-alive and reception), called from the loop.
  virtual void loop() = 0;
  virtual void setMessageHandler(MessageHandler handler) = 0;
};
