// Snapshot of an internet link, reported by the "statusRede" command.
#pragma once

#include <Arduino.h>

struct LinkStatus {
  /// Link up right now.
  bool connected = false;
  /// 4G: carrier of the SIM (e.g. VIVO). Wi-Fi: network name (SSID).
  String name;
  /// 4G: MCC+MNC read from the SIM IMSI.
  String code;
  /// 4G: APN used in the last attempt.
  String apn;
  /// Last attempt: "connected", "failed", "not_attempted", "no_sim" or "unknown_carrier".
  String attempt = "not_attempted";
  /// Why the last attempt failed (empty when it worked).
  String detail;
  /// 4G: network the modem currently sees (AT+COPS?), e.g. "VIVO".
  String operatorName;
  /// 4G: registration state (e.g. REGISTERED_HOME, NOT_REGISTERED).
  String registration;
  /// Signal in dBm; `hasSignal` is false when unknown (CSQ=99).
  int signalDbm = 0;
  bool hasSignal = false;
  String ip;
};
