// Estado do chip SIM, com debounce para remoção e reinserção em operação.
#pragma once

#include <Arduino.h>

#include "../core/logger.h"
#include "modem_at.h"

class SimMonitor {
 public:
  enum Status : int { kUnknown = 0, kAbsent = 1, kPinRequired = 2, kReady = 3, kPukRequired = 4 };

  SimMonitor(ModemAt& modem, ILogger& log) : modem_(modem), log_(log) {}

  /// Consulta AT+CPIN? e devolve o [Status].
  int status();
  bool isReady() { return status() == kReady; }

  /// Aguarda o SIM ficar pronto por até [timeoutMs].
  bool waitForReady(unsigned long timeoutMs = 60000UL);

  /// `true` depois de [kSimAbsentConfirmThreshold] leituras seguidas sem SIM.
  bool detectConfirmedRemoval();
  /// `true` depois de [kSimReadyConfirmThreshold] leituras seguidas com SIM pronto.
  bool detectConfirmedReady();
  void resetDebounce();

  static String toString(int status);
  static bool isOperational(int status) { return status == kReady; }
  static bool isAbsent(int status) {
    return status == kAbsent || status == kUnknown || status == kPinRequired || status == kPukRequired;
  }

 private:
  ModemAt& modem_;
  ILogger& log_;
  unsigned long lastPoll_ = 0;
  int absentCount_ = 0;
  int readyCount_ = 0;
  bool removalLatched_ = false;
};
