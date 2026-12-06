// System parameters (topics, timings, carriers and outputs).
// Credentials live in secrets.h (not versioned; see secrets.example.h).
#pragma once

#include <Arduino.h>

#include "../../../secrets.h"

namespace cfg {


// ---------------------------------------------------------------- Wi-Fi
constexpr const char* kWifiSsid = WIFI_SSID;
constexpr const char* kWifiPassword = WIFI_PASSWORD;
constexpr unsigned long kWifiConnectTimeoutMs = 30000UL;

// ---------------------------------------------------------------- MQTT
constexpr const char* kMqttServer = MQTT_SERVER;
constexpr uint16_t kMqttPort = 8883;
constexpr const char* kMqttUser = MQTT_USER;
constexpr const char* kMqttPassword = MQTT_PASSWORD;
constexpr const char* kClientIdPrefix = "bovitrace-";
constexpr int kMqttConnectAttempts = 5;

// Every board uses its own topics: rastreador/<device id>/<channel> (see
// DeviceTopics). The device id comes from the chip, so all boards run the same
// firmware. Topic names are protocol values shared with the app.
constexpr const char* kTopicRoot = "rastreador";
constexpr const char* kFirmwareVersion = "4.0.0";
// Modem files: one per root of the built-in bundle (bovi_ca<N>.pem – the A7670
// takes a single certificate per file) and a certificate sent by the app.
constexpr const char* kModemCaPrefix = "bovi_ca";
// Largest MQTT message handled (a setup with a 3900-byte certificate is ~4.4 KB).
constexpr size_t kMaxMqttMessageBytes = 6144;
// Receive buffer of the modem serial port (largest MQTT message + AT traffic).
constexpr size_t kModemRxBufferBytes = 8192;
constexpr const char* kModemCustomCaFilename = "bovi_custom.pem";

// ---------------------------------------------------------------- timings
constexpr unsigned long kGpsIntervalMs = 60000UL;
constexpr unsigned long kNetworkCheckIntervalMs = 15000UL;
constexpr unsigned long kMqttReconnectIntervalMs = 5000UL;
constexpr unsigned long kCellularRecoveryIntervalMs = 20000UL;
constexpr unsigned long kWifiRecoveryIntervalMs = 15000UL;
constexpr unsigned long kSimPollIntervalMs = 4000UL;
constexpr unsigned long kCellularReturnIntervalMs = 30000UL;
constexpr unsigned long kMqttPriorityHoldMs = 5000UL;

// ---------------------------------------------------------------- SIM
constexpr int kSimAbsentConfirmThreshold = 2;
constexpr int kSimReadyConfirmThreshold = 2;
constexpr unsigned long kBootSimWaitMs = 10000UL;

// Mobile network registration. A cold LTE scan can take 30-90 s, so the radio
// is only restarted after a long stretch without any signal.
constexpr unsigned long kRegistrationTimeoutMs = 120000UL;
constexpr unsigned long kRadioRecoveryAfterMs = 60000UL;
constexpr unsigned long kRegistrationPollMs = 2000UL;

// ---------------------------------------------------------------- GNSS
constexpr int kGpsMaxAttempts = 60;
constexpr unsigned long kGpsInitialWaitMs = 30000UL;
constexpr unsigned long kGpsRetryWaitMs = 5000UL;

// ---------------------------------------------------------------- carriers
struct ApnConfig {
  const char* carrier;
  const char* apn;
  const char* user;
  const char* pass;
  /// Comma-separated MCC+MNC codes (first 5 digits of the SIM IMSI) of the carrier.
  const char* plmns;
};

/// The APN is chosen from the SIM IMSI (AT+CIMI). Only a SIM from an unknown
/// carrier makes the firmware try every APN in this order.
inline constexpr ApnConfig kApns[] = {
    {"VIVO", "zap.vivo.com.br", "vivo", "vivo", "72406,72410,72411,72423"},
    {"TIM", "timbrasil.br", "tim", "tim", "72402,72403,72404"},
    {"CLARO", "claro.com.br", "claro", "claro", "72405"},
};
constexpr int kApnCount = sizeof(kApns) / sizeof(kApns[0]);

}  // namespace cfg
