// 4G link through the A7670E modem: radio setup, registration, carriers in sequence.
#pragma once

#include "../../core/config/app_config.h"
#include "../../core/logging/logger.h"
#include "../../core/utils/priority_window.h"
#include "../../domain/entities/device_settings.h"
#include "../../domain/entities/network_state.h"
#include "../../domain/repositories/i_network_link.h"
#include "../datasources/modem_at.h"
#include "../datasources/sim_monitor.h"

class CellularLink : public INetworkLink {
 public:
  CellularLink(ModemAt& modem, SimMonitor& sim, const DeviceSettings& settings, NetworkState& state,
               PriorityWindow& priority, ILogger& log)
      : modem_(modem), sim_(sim), settings_(settings), state_(state), priority_(priority), log_(log) {}

  /// Picks the APN from the SIM IMSI; tries every APN only for unknown carriers.
  bool connect() override;
  /// Closes the mobile data session.
  void disconnect() override;
  bool isHealthy() override;
  /// SIM, signal and registration in the log.
  void logDiagnostics() override;
  LinkStatus status() override;

 private:
  bool connectWithApn(const cfg::ApnConfig& apn);
  bool configureRadioBeforeRegistration();
  bool forceAutomaticOperatorSelection();
  bool cleanNetworkStateBeforeApn();
  bool reattachPacketDomain();
  bool recoverRadioFromUnknownSignal();
  bool waitForRegistration(unsigned long timeoutMs);

  /// Carrier whose MCC+MNC matches the IMSI, or nullptr.
  static const cfg::ApnConfig* findApnForImsi(const String& imsi);
  void recordAttempt(const String& attempt, const String& detail);
  /// SIM IMSI read with AT+CIMI (empty when unavailable).
  String readImsi();
  String currentOperator();
  static String regToString(int reg);
  static String csqToDbm(int csq);

  ModemAt& modem_;
  SimMonitor& sim_;
  const DeviceSettings& settings_;
  NetworkState& state_;
  PriorityWindow& priority_;
  ILogger& log_;
  LinkStatus last_;  // outcome of the last connect() (carrier, APN, result)
};
