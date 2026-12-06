// System parameters (topics, timings, carriers and outputs).
// Credentials live in secrets.h (not versioned; see secrets.example.h).
#pragma once

#include <Arduino.h>

#include "../../../secrets.h"

namespace cfg {

// ---------------------------------------------------------------- outputs
constexpr uint8_t kMotorPin = 17;
constexpr uint8_t kLedPin = 33;

// ---------------------------------------------------------------- Wi-Fi
constexpr const char* kWifiSsid = WIFI_SSID;
constexpr const char* kWifiPassword = WIFI_PASSWORD;
constexpr unsigned long kWifiConnectTimeoutMs = 30000UL;

// ---------------------------------------------------------------- MQTT
constexpr const char* kMqttServer = MQTT_SERVER;
constexpr uint16_t kMqttPort = 8883;
constexpr const char* kMqttUser = MQTT_USER;
constexpr const char* kMqttPassword = MQTT_PASSWORD;
constexpr const char* kClientIdPrefix = "ESP32-A7670E-";
constexpr int kMqttConnectAttempts = 5;

// Topic names are protocol values shared with the app (kept in Portuguese).
constexpr const char* kTopicPosition = "rastreador";  // published positions
constexpr const char* kTopicCommands = "rastreador";  // subscribed topic
constexpr const char* kTopicHello = "firstAttemptConnection";
constexpr const char* kHelloMessage = "Communication working properly";
constexpr const char* kTopicAck = "rastreador/ack";
constexpr const char* kTopicStatus = "rastreador/status";  // answer to the "statusRede" command
constexpr const char* kTopicConfig = "rastreador/config";  // retained alert config from the app (subscribed)
constexpr const char* kTopicSms = "rastreador/sms";        // test SMS request from the app (subscribed)
constexpr const char* kModemCaFilename = "hivemq_ca.pem";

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
