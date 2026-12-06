// SIM card state over AT+CPIN?, with debounce for removal and reinsertion.
#pragma once

#include <Arduino.h>

#include "../../core/logging/logger.h"
#include "../../domain/repositories/i_sim_monitor.h"
#include "modem_at.h"

class SimMonitor : public ISimMonitor {
 public:
  enum Status : int { kUnknown = 0, kAbsent = 1, kPinRequired = 2, kReady = 3, kPukRequired = 4 };

  SimMonitor(ModemAt& modem, ILogger& log) : modem_(modem), log_(log) {}

  /// Queries AT+CPIN? and returns a [Status].
  int status();
  bool isReady() override { return status() == kReady; }
  bool waitForReady(unsigned long timeoutMs) override;
  bool detectConfirmedRemoval() override;
  bool detectConfirmedReady() override;
  void resetDebounce() override;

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
