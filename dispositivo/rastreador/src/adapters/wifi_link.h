// Enlace Wi-Fi (modo estação), usado como alternativa ao 4G.
#pragma once

#include <Arduino.h>

#include <functional>

#include "../core/logger.h"
#include "../core/network_state.h"
#include "../core/priority_window.h"
#include "../ports/i_network_link.h"

class WifiLink : public INetworkLink {
 public:
  WifiLink(const char* ssid, const char* password, NetworkState& state, PriorityWindow& priority, ILogger& log)
      : ssid_(ssid), password_(password), state_(state), priority_(priority), log_(log) {}

  /// Executado enquanto aguarda a associação (mantém o MQTT vivo).
  void setIdleHook(std::function<void()> hook) { idleHook_ = hook; }

  bool connect() override;
  void disconnect() override;
  bool isHealthy() override;
  bool isAssociated();

 private:
  const char* ssid_;
  const char* password_;
  NetworkState& state_;
  PriorityWindow& priority_;
  ILogger& log_;
  std::function<void()> idleHook_;
};
