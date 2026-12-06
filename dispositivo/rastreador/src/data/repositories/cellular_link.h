// 4G link through the A7670E modem: radio setup, registration, carriers in sequence.
#pragma once

#include "../../core/config/app_config.h"
#include "../../core/logging/logger.h"
#include "../../core/utils/priority_window.h"
#include "../../domain/entities/network_state.h"
#include "../../domain/repositories/i_network_link.h"
#include "../datasources/modem_at.h"
#include "../datasources/sim_monitor.h"

class CellularLink : public INetworkLink {
 public:
  CellularLink(ModemAt& modem, SimMonitor& sim, NetworkState& state, PriorityWindow& priority, ILogger& log)
      : modem_(modem), sim_(sim), state_(state), priority_(priority), log_(log) {}

  /// Tries the carriers in sequence (VIVO, TIM, CLARO).
  bool connect() override;
  /// Closes the mobile data session.
  void disconnect() override;
  bool isHealthy() override;
  /// SIM, signal and registration in the log.
  void logDiagnostics() override;

 private:
  bool connectWithApn(const cfg::ApnConfig& apn);
  bool configureRadioBeforeRegistration();
  bool forceAutomaticOperatorSelection();
  bool cleanNetworkStateBeforeApn();
  bool reattachPacketDomain();
  bool recoverRadioFromUnknownSignal();
  bool waitForRegistration(unsigned long timeoutMs);

  static String regToString(int reg);
  static String csqToDbm(int csq);

  ModemAt& modem_;
  SimMonitor& sim_;
  NetworkState& state_;
  PriorityWindow& priority_;
  ILogger& log_;
};
