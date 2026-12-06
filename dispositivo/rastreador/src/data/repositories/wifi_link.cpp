#include "wifi_link.h"

#include <WiFi.h>

#include "../../core/config/app_config.h"

bool WifiLink::isAssociated() { return WiFi.status() == WL_CONNECTED; }

bool WifiLink::isHealthy() {
  wl_status_t st = WiFi.status();
  log_.info("Wi-Fi health -> Status=" + String((int)st) + " | RSSI=" + String(WiFi.RSSI()) + " dBm");
  return st == WL_CONNECTED;
}

void WifiLink::disconnect() {
  if (WiFi.status() == WL_CONNECTED) log_.info("Disconnecting Wi-Fi");
  WiFi.disconnect(true, false);
  state_.usingWifi = false;
}

bool WifiLink::connect() {
  if (priority_.isActive()) {
    log_.warn("Wi-Fi connection paused by MQTT priority");
    return false;
  }

  log_.step("WIFI FALLBACK");
  WiFi.mode(WIFI_STA);
  WiFi.begin(settings_.wifiSsid.c_str(), settings_.wifiPass.c_str());

  unsigned long start = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - start < cfg::kWifiConnectTimeoutMs) {
    if (idleHook_) idleHook_();
    if (priority_.isActive()) {
      log_.warn("Wi-Fi connection interrupted by MQTT priority");
      return false;
    }
    log_.progress(".");
    delay(500);
  }
  log_.endProgress();

  if (WiFi.status() != WL_CONNECTED) {
    log_.err("Wi-Fi connection failed");
    return false;
  }

  log_.ok("Wi-Fi connected");
  log_.info("Wi-Fi IP: " + WiFi.localIP().toString());
  log_.info("Wi-Fi RSSI: " + String(WiFi.RSSI()) + " dBm");
  state_.useWifi();
  return true;
}

LinkStatus WifiLink::status() {
  LinkStatus s;
  s.name = settings_.wifiSsid;
  s.connected = WiFi.status() == WL_CONNECTED;
  s.attempt = s.connected ? "connected" : (state_.usingWifi ? "failed" : "not_attempted");
  if (s.connected) {
    s.hasSignal = true;
    s.signalDbm = WiFi.RSSI();
    s.ip = WiFi.localIP().toString();
  }
  return s;
}
