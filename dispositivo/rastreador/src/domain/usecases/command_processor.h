// Use case: run remote commands and answer with an ACK.
#pragma once

#include <Arduino.h>

#include <functional>

#include "../../core/logging/logger.h"
#include "../../core/utils/priority_window.h"
#include "../entities/network_state.h"
#include "../repositories/i_actuator.h"
#include "../repositories/i_network_link.h"

/// Publishes [payload] on [topic]; returns `true` when sent.
using Publisher = std::function<bool(const String& topic, const String& payload)>;

class CommandProcessor {
 public:
  CommandProcessor(IActuator& actuator, INetworkLink& cellular, INetworkLink& wifi, NetworkState& state,
                   PriorityWindow& priority, ILogger& log)
      : actuator_(actuator), cellular_(cellular), wifi_(wifi), state_(state), priority_(priority), log_(log) {}

  void setPublisher(Publisher publisher) { publish_ = publisher; }
  /// Extra JSON object added to the network report as "alerts" (optional).
  void setAlertsStatus(std::function<String()> provider) { alertsStatus_ = provider; }

  /// Handles an incoming message: opens the priority window, runs the command
  /// (ligarMotor, desligarMotor, ligarLed, desligarLed, statusRede) and publishes the ACK.
  void handle(const String& topic, const String& payload);

  /// ACK JSON: {"type":"ack","cmd":...,"status":...,"detail":...,"network":...,"millis":...}.
  String buildAck(const String& command, const String& status, const String& detail) const;

  /// Network report JSON published on rastreador/status by "statusRede".
  String buildNetworkStatus();

 private:
  IActuator& actuator_;
  INetworkLink& cellular_;
  INetworkLink& wifi_;
  NetworkState& state_;
  PriorityWindow& priority_;
  ILogger& log_;
  Publisher publish_;
  std::function<String()> alertsStatus_;
};
