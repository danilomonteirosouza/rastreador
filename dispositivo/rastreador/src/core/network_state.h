// Estado compartilhado da conectividade (qual interface está em uso).
#pragma once

struct NetworkState {
  bool usingGsm = false;
  bool usingWifi = false;
  /// `true` depois que o boot conectou à internet e ao broker.
  bool systemReady = false;

  void useGsm() {
    usingGsm = true;
    usingWifi = false;
  }

  void useWifi() {
    usingWifi = true;
    usingGsm = false;
  }

  /// Nome curto da interface (usado no ACK): "4G", "WiFi" ou "NONE".
  const char* shortName() const { return usingGsm ? "4G" : (usingWifi ? "WiFi" : "NONE"); }

  /// Nome para log: "4G", "Wi-Fi" ou "NENHUMA".
  const char* displayName() const { return usingGsm ? "4G" : (usingWifi ? "Wi-Fi" : "NENHUMA"); }
};
