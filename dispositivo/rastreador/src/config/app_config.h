// Parâmetros do sistema (tópicos, tempos, operadoras e saídas).
// Credenciais ficam em secrets.h (não versionado; ver secrets.example.h).
#pragma once

#include <Arduino.h>

#include "../../secrets.h"

namespace cfg {

// ---------------------------------------------------------------- saídas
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

constexpr const char* kTopicPosition = "rastreador";  // posições publicadas
constexpr const char* kTopicCommands = "rastreador";  // tópico assinado
constexpr const char* kTopicHello = "firstAttemptConnection";
constexpr const char* kHelloMessage = "Communication working properly";
constexpr const char* kTopicAck = "rastreador/ack";
constexpr const char* kModemCaFilename = "hivemq_ca.pem";

// ---------------------------------------------------------------- tempos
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

// ---------------------------------------------------------------- GNSS
constexpr int kGpsMaxAttempts = 60;
constexpr unsigned long kGpsInitialWaitMs = 30000UL;
constexpr unsigned long kGpsRetryWaitMs = 5000UL;

// ---------------------------------------------------------------- operadoras
struct ApnConfig {
  const char* operadora;
  const char* apn;
  const char* user;
  const char* pass;
};

inline constexpr ApnConfig kApns[] = {
    {"VIVO", "zap.vivo.com.br", "vivo", "vivo"},
    {"TIM", "timbrasil.br", "tim", "tim"},
    {"CLARO", "java.claro.com.br", "Claro", "Claro"},
};
constexpr int kApnCount = sizeof(kApns) / sizeof(kApns[0]);

constexpr size_t kMsgBufferSize = 512;

}  // namespace cfg
