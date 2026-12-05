// Enlace 4G pelo modem A7670E: preparo do rádio, registro, APNs em sequência.
#pragma once

#include "../config/app_config.h"
#include "../core/logger.h"
#include "../core/network_state.h"
#include "../core/priority_window.h"
#include "../hal/modem_at.h"
#include "../hal/sim_monitor.h"
#include "../ports/i_network_link.h"

class CellularLink : public INetworkLink {
 public:
  CellularLink(ModemAt& modem, SimMonitor& sim, NetworkState& state, PriorityWindow& priority, ILogger& log)
      : modem_(modem), sim_(sim), state_(state), priority_(priority), log_(log) {}

  /// Tenta as operadoras em sequência (VIVO, TIM, CLARO).
  bool connect() override;
  /// Encerra a sessão de dados móveis.
  void disconnect() override;
  bool isHealthy() override;

  /// SIM, sinal e registro atuais, no log.
  void logSnapshot();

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
