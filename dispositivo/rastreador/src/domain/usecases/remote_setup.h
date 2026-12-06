// Use case: network settings changed from the app, over the air.
//
// The app publishes (retained) on rastreador/<id>/setup:
//   {"v":3,"mqtt":{"host":"..","port":8883,"user":"..","pass":".."},
//    "wifi":{"ssid":"..","pass":".."},"apn":{"name":"","user":"","pass":""}}
// Only the blocks present are changed; "v" must grow (older versions are ignored).
//
// Wi-Fi/APN changes that do not affect the current connection are saved at
// once. A broker change (or a Wi-Fi change while on Wi-Fi) is applied with a
// safety net: the device acks "applying" on the current broker, reconnects
// with the new values and confirms there; if it cannot connect within 2
// minutes it restores the previous settings by itself and reports "rolled back".
#pragma once

#include <Arduino.h>

#include <functional>

#include "../../core/logging/logger.h"
#include "../entities/device_settings.h"
#include "../entities/device_topics.h"
#include "../entities/network_state.h"
#include "../repositories/i_settings_store.h"

class RemoteSetup {
 public:
  using Publisher = std::function<bool(const String& topic, const String& payload)>;

  RemoteSetup(DeviceSettings& settings, ISettingsStore& store, const DeviceTopics& topics, NetworkState& state,
              ILogger& log)
      : settings_(settings), store_(store), topics_(topics), state_(state), log_(log) {}

  void setPublisher(Publisher publisher) { publish_ = publisher; }
  /// Drops the MQTT session so it reconnects with the current settings.
  void setRestartMqtt(std::function<void()> f) { restartMqtt_ = f; }
  /// Reconnects the Wi-Fi with the current settings (only when it is in use).
  void setRestartWifi(std::function<void()> f) { restartWifi_ = f; }
  void setMqttConnected(std::function<bool()> f) { mqttConnected_ = f; }
  /// Receives a short summary of the settings now in effect (sent by SMS).
  void setNotifier(std::function<void(const String&)> f) { notify_ = f; }

  /// Called from the MQTT callback: only stores the request.
  void handle(const String& payload);
  /// Applies, confirms or rolls back (main loop).
  void loop();
  /// Summary for the network report (no passwords).
  String statusJson() const;

 private:
  void apply();
  void ack(const String& status, const String& detail, uint32_t version);
  /// "Broker host:port, Wi-Fi ssid, APN auto" – no passwords, fits one SMS.
  String summary() const;

  DeviceSettings& settings_;
  ISettingsStore& store_;
  const DeviceTopics& topics_;
  NetworkState& state_;
  ILogger& log_;
  Publisher publish_;
  std::function<void()> restartMqtt_;
  std::function<void()> restartWifi_;
  std::function<bool()> mqttConnected_;
  std::function<void(const String&)> notify_;

  bool hasRequest_ = false;
  String request_;

  bool pending_ = false;  // new settings in use, waiting for a broker connection
  bool sawDrop_ = false;  // the old session was closed after applying
  bool wifiRestarted_ = false;
  unsigned long pendingSince_ = 0;
  uint32_t pendingVersion_ = 0;
  DeviceSettings previous_;
  String lateAck_;        // ack to publish once connected again (after a rollback)
  String lateAckDetail_;
  uint32_t lateAckVersion_ = 0;
};
