// Use case: run remote commands and answer with an ACK.
#pragma once

#include <Arduino.h>

#include <functional>

#include "../../core/logging/logger.h"
#include "../../core/utils/priority_window.h"
#include "../entities/device_topics.h"
#include "../entities/network_state.h"
#include "../repositories/i_network_link.h"

/// Publishes [payload] on [topic]; returns `true` when sent.
using Publisher = std::function<bool(const String& topic, const String& payload)>;

class CommandProcessor {
 public:
  CommandProcessor(INetworkLink& cellular, INetworkLink& wifi, NetworkState& state, const DeviceTopics& topics,
                   PriorityWindow& priority, ILogger& log)
      : cellular_(cellular), wifi_(wifi), state_(state), topics_(topics), priority_(priority), log_(log) {}

  void setPublisher(Publisher publisher) { publish_ = publisher; }
  /// Extra JSON object added to the network report as "alerts" (optional).
  void setAlertsStatus(std::function<String()> provider) { alertsStatus_ = provider; }
  /// Extra JSON object added to the network report as "setup" (optional).
  void setSetupStatus(std::function<String()> provider) { setupStatus_ = provider; }
  /// Output commands (configured in the app): `true` when handled.
  void setOutputHandler(std::function<bool(const String& command, String& detail)> handler) { outputs_ = handler; }
  /// Extra JSON object added to the network report as "io" (optional).
  void setOutputStatus(std::function<String()> provider) { outputStatus_ = provider; }
  /// Called for the "testeSms" command.
  void setTestSmsHandler(std::function<void()> handler) { testSms_ = handler; }

  /// Handles an incoming message: opens the priority window, runs the command
  /// (output commands configured in the app, statusRede, testeSms)
  /// received on rastreador/<id>/cmd and publishes the ACK on rastreador/<id>/ack.
  void handle(const String& topic, const String& payload);

  /// ACK JSON: {"type":"ack","cmd":...,"status":...,"detail":...,"network":...,"millis":...}.
  String buildAck(const String& command, const String& status, const String& detail) const;

  /// Network report JSON published on rastreador/status by "statusRede".
  String buildNetworkStatus();

 private:
  INetworkLink& cellular_;
  INetworkLink& wifi_;
  NetworkState& state_;
  const DeviceTopics& topics_;
  PriorityWindow& priority_;
  ILogger& log_;
  Publisher publish_;
  std::function<String()> alertsStatus_;
  std::function<void()> testSms_;
  std::function<String()> setupStatus_;
  std::function<bool(const String&, String&)> outputs_;
  std::function<String()> outputStatus_;
};
