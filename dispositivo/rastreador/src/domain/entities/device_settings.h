// Everything the device needs to work on its own, set from the app over MQTT
// (rastreador/<id>/setup) and kept in the device flash (NVS). The values in
// secrets.h are only the factory defaults used before the first remote setup.
#pragma once

#include <Arduino.h>

#include "../../core/config/app_config.h"

struct DeviceSettings {
  String mqttHost;
  uint16_t mqttPort = 8883;
  String mqttUser;
  String mqttPass;
  /// TLS (default). Without it only for a private network broker.
  bool mqttTls = true;
  /// Root certificate (PEM) sent by the app for a broker outside the built-in
  /// bundle; empty = the bundle (see root_ca.cpp).
  String mqttCa;
  String wifiSsid;
  String wifiPass;
  /// Empty APN = automatic (carrier detected from the SIM).
  String apn;
  String apnUser;
  String apnPass;
  /// Version of the last remote setup applied (0 = factory defaults).
  uint32_t version = 0;
  /// Last version that could not connect and was rolled back (never retried).
  uint32_t failedVersion = 0;

  static DeviceSettings factoryDefaults() {
    DeviceSettings s;
    s.mqttHost = cfg::kMqttServer;
    s.mqttPort = cfg::kMqttPort;
    s.mqttUser = cfg::kMqttUser;
    s.mqttPass = cfg::kMqttPassword;
    s.wifiSsid = cfg::kWifiSsid;
    s.wifiPass = cfg::kWifiPassword;
    return s;
  }

  bool sameBroker(const DeviceSettings& o) const {
    return mqttHost == o.mqttHost && mqttPort == o.mqttPort && mqttUser == o.mqttUser && mqttPass == o.mqttPass &&
           mqttTls == o.mqttTls && mqttCa == o.mqttCa;
  }
  bool sameWifi(const DeviceSettings& o) const { return wifiSsid == o.wifiSsid && wifiPass == o.wifiPass; }
};
