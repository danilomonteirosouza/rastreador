// Caso de uso: manter o rastreador conectado (4G preferencial, Wi-Fi como
// alternativa) e com sessão MQTT ativa na interface em uso.
#pragma once

#include <Arduino.h>

#include "../adapters/cellular_link.h"
#include "../adapters/modem_mqtt_transport.h"
#include "../adapters/wifi_link.h"
#include "../adapters/wifi_mqtt_transport.h"
#include "../core/logger.h"
#include "../core/network_state.h"
#include "../core/priority_window.h"
#include "../hal/sim_monitor.h"

class ConnectivityManager {
 public:
  ConnectivityManager(CellularLink& cellular, WifiLink& wifi, SimMonitor& sim, ModemMqttTransport& modemMqtt,
                      WifiMqttTransport& wifiMqtt, NetworkState& state, PriorityWindow& priority, ILogger& log)
      : cellular_(cellular),
        wifi_(wifi),
        sim_(sim),
        modemMqtt_(modemMqtt),
        wifiMqtt_(wifiMqtt),
        state_(state),
        priority_(priority),
        log_(log) {}

  /// Boot: SIM pronto → 4G (com Wi-Fi de reserva); sem SIM → Wi-Fi direto.
  /// Depois conecta ao broker. `false` se não houver internet ou broker.
  bool bootConnect();

  /// Mantém vivo o MQTT do Wi-Fi (chamado também durante esperas longas).
  void serviceTransport();
  /// Lê mensagens não solicitadas do modem (MQTT do 4G).
  void pollModem() { modemMqtt_.loop(); }

  bool mqttConnected();
  /// Reconecta o MQTT se caiu (no máximo a cada 5 s).
  void ensureMqtt();
  /// Supervisão periódica (a cada 15 s): saúde do enlace e failover 4G ⇄ Wi-Fi.
  void supervise();

  /// Publica pela interface em uso.
  bool publish(const String& topic, const String& payload);

 private:
  bool connectInternetWithFallback();
  void prepareClients();
  bool connectMqtt();
  bool switchToWifi();
  bool switchToCellular();
  void superviseCellular();
  void superviseWifi();
  void superviseNoInterface();

  CellularLink& cellular_;
  WifiLink& wifi_;
  SimMonitor& sim_;
  ModemMqttTransport& modemMqtt_;
  WifiMqttTransport& wifiMqtt_;
  NetworkState& state_;
  PriorityWindow& priority_;
  ILogger& log_;

  unsigned long lastNetworkCheck_ = 0;
  unsigned long lastMqttReconnect_ = 0;
  unsigned long lastCellularRecovery_ = 0;
  unsigned long lastWifiRecovery_ = 0;
  unsigned long lastCellularReturn_ = 0;
};
