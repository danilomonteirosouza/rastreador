// Use case: keep the tracker online (4G preferred, Wi-Fi as fallback) with an
// MQTT session on the interface in use. Depends only on domain contracts.
#pragma once

#include <Arduino.h>

#include "../../core/logging/logger.h"
#include "../../core/utils/priority_window.h"
#include "../entities/network_state.h"
#include "../repositories/i_message_transport.h"
#include "../repositories/i_network_link.h"
#include "../repositories/i_sim_monitor.h"

class ConnectivityManager {
 public:
  ConnectivityManager(INetworkLink& cellular, INetworkLink& wifi, ISimMonitor& sim, IMessageTransport& cellularMqtt,
                      IMessageTransport& wifiMqtt, NetworkState& state, PriorityWindow& priority, ILogger& log)
      : cellular_(cellular),
        wifi_(wifi),
        sim_(sim),
        cellularMqtt_(cellularMqtt),
        wifiMqtt_(wifiMqtt),
        state_(state),
        priority_(priority),
        log_(log) {}

  /// Boot: SIM ready → 4G (Wi-Fi as fallback); no SIM → straight to Wi-Fi.
  /// Then connects to the broker. `false` without internet or broker.
  bool bootConnect();

  /// Keeps the Wi-Fi MQTT session alive (also called during long waits).
  void serviceTransport();
  /// Reads unsolicited modem lines (4G MQTT reception).
  void pollModem() { cellularMqtt_.loop(); }

  bool mqttConnected();
  /// Reconnects MQTT when it dropped (at most every 5 s).
  void ensureMqtt();
  /// Periodic supervision (every 15 s): link health and 4G ⇄ Wi-Fi failover.
  void supervise();

  /// Drops the MQTT session; ensureMqtt reconnects with the current settings.
  void restartMqtt();
  /// Reconnects the Wi-Fi with the current settings when it is the interface in use.
  void restartWifi();

  /// Publishes through the interface in use.
  bool publish(const String& topic, const String& payload, bool retained = false);

 private:
  bool connectInternetWithFallback();
  void prepareClients();
  bool connectMqtt();
  bool switchToWifi();
  bool switchToCellular();
  void superviseCellular();
  void superviseWifi();
  void superviseNoInterface();

  INetworkLink& cellular_;
  INetworkLink& wifi_;
  ISimMonitor& sim_;
  IMessageTransport& cellularMqtt_;
  IMessageTransport& wifiMqtt_;
  NetworkState& state_;
  PriorityWindow& priority_;
  ILogger& log_;

  unsigned long lastNetworkCheck_ = 0;
  unsigned long lastMqttReconnect_ = 0;
  unsigned long lastCellularRecovery_ = 0;
  unsigned long lastWifiRecovery_ = 0;
  unsigned long lastCellularReturn_ = 0;
};
