// SMS through the A7670 modem (text mode, AT+CMGS).
#pragma once

#include "../../core/logging/logger.h"
#include "../../domain/repositories/i_sms_sender.h"
#include "../datasources/modem_at.h"
#include "../datasources/sim_monitor.h"

class ModemSmsSender : public ISmsSender {
 public:
  ModemSmsSender(ModemAt& modem, SimMonitor& sim, ILogger& log) : modem_(modem), sim_(sim), log_(log) {}

  bool canSend(String& reason) override;
  bool send(const String& to, const String& text, String& error) override;

 private:
  ModemAt& modem_;
  SimMonitor& sim_;
  ILogger& log_;
};
