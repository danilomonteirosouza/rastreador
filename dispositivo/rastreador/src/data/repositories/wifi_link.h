// Wi-Fi link (station mode), used as the 4G fallback.
#pragma once

#include <Arduino.h>

#include <functional>

#include "../../core/logging/logger.h"
#include "../../core/utils/priority_window.h"
#include "../../domain/entities/device_settings.h"
#include "../../domain/entities/network_state.h"
#include "../../domain/repositories/i_network_link.h"

class WifiLink : public INetworkLink {
 public:
  WifiLink(const DeviceSettings& settings, NetworkState& state, PriorityWindow& priority, ILogger& log)
      : settings_(settings), state_(state), priority_(priority), log_(log) {}

  /// Runs while waiting for the association (keeps MQTT alive).
  void setIdleHook(std::function<void()> hook) { idleHook_ = hook; }

  bool connect() override;
  void disconnect() override;
  bool isHealthy() override;
  LinkStatus status() override;
  bool isAssociated();

 private:
  const DeviceSettings& settings_;
  NetworkState& state_;
  PriorityWindow& priority_;
  ILogger& log_;
  std::function<void()> idleHook_;
};
