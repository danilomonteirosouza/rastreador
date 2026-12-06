// Shared connectivity state (which interface is in use).
#pragma once

struct NetworkState {
  bool usingGsm = false;
  bool usingWifi = false;
  /// `true` once boot reached the internet and the broker.
  bool systemReady = false;

  void useGsm() {
    usingGsm = true;
    usingWifi = false;
  }

  void useWifi() {
    usingWifi = true;
    usingGsm = false;
  }

  /// Short name used in the ACK: "4G", "WiFi" or "NONE".
  const char* shortName() const { return usingGsm ? "4G" : (usingWifi ? "WiFi" : "NONE"); }

  /// Name used in logs.
  const char* displayName() const { return usingGsm ? "4G" : (usingWifi ? "Wi-Fi" : "NONE"); }
};
