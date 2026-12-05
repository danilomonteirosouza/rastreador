#include "wifi_link.h"

#include <WiFi.h>

#include "../config/app_config.h"

bool WifiLink::isAssociated() { return WiFi.status() == WL_CONNECTED; }

bool WifiLink::isHealthy() {
  wl_status_t st = WiFi.status();
  log_.info("Saúde Wi-Fi -> Status=" + String((int)st) + " | RSSI=" + String(WiFi.RSSI()) + " dBm");
  return st == WL_CONNECTED;
}

void WifiLink::disconnect() {
  if (WiFi.status() == WL_CONNECTED) log_.info("Desconectando Wi-Fi");
  WiFi.disconnect(true, false);
  state_.usingWifi = false;
}

bool WifiLink::connect() {
  if (priority_.isActive()) {
    log_.warn("Conexão Wi-Fi pausada por prioridade MQTT");
    return false;
  }

  log_.step("FALLBACK WIFI");

  WiFi.mode(WIFI_STA);
  WiFi.begin(ssid_, password_);

  unsigned long start = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - start < cfg::kWifiConnectTimeoutMs) {
    if (idleHook_) idleHook_();

    if (priority_.isActive()) {
      log_.warn("Conexão Wi-Fi interrompida por prioridade MQTT");
      return false;
    }

    log_.progress(".");
    delay(500);
  }
  log_.endProgress();

  if (WiFi.status() != WL_CONNECTED) {
    log_.err("Falha ao conectar no Wi-Fi");
    return false;
  }

  log_.ok("Wi-Fi conectado");
  log_.info("IP Wi-Fi: " + WiFi.localIP().toString());
  log_.info("RSSI Wi-Fi: " + String(WiFi.RSSI()) + " dBm");

  state_.useWifi();
  return true;
}
