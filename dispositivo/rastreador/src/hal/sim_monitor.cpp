#include "sim_monitor.h"

#include "../config/app_config.h"

String SimMonitor::toString(int status) {
  switch (status) {
    case kUnknown: return "DESCONHECIDO/NAO PRONTO";
    case kAbsent: return "SIM AUSENTE";
    case kPinRequired: return "PIN NECESSARIO";
    case kReady: return "SIM PRONTO";
    case kPukRequired: return "PUK NECESSARIO";
    default: return "STATUS " + String(status);
  }
}

int SimMonitor::status() {
  String resp;
  if (!modem_.sendOk("AT+CPIN?", 1200, &resp)) {
    log_.warn("Falha ao consultar status do SIM por AT+CPIN?");
    return kUnknown;
  }

  String upper = resp;
  upper.toUpperCase();
  if (upper.indexOf("READY") >= 0) return kReady;
  if (upper.indexOf("SIM REMOVED") >= 0) return kAbsent;
  if (upper.indexOf("SIM PIN") >= 0 || upper.indexOf("PIN REQUIRED") >= 0) return kPinRequired;
  if (upper.indexOf("SIM PUK") >= 0 || upper.indexOf("PUK REQUIRED") >= 0) return kPukRequired;
  return kUnknown;
}

bool SimMonitor::waitForReady(unsigned long timeoutMs) {
  log_.step("VERIFICACAO DO SIM");

  unsigned long start = millis();
  int lastStatus = -1;

  while (millis() - start < timeoutMs) {
    int simStatus = status();
    if (simStatus != lastStatus) {
      log_.info("SIM status: " + toString(simStatus));
      lastStatus = simStatus;
    }
    if (simStatus == kReady) {
      log_.ok("SIM card pronto");
      return true;
    }
    if (simStatus == kPinRequired) log_.err("SIM bloqueado por PIN");
    if (simStatus == kAbsent) log_.warn("SIM ausente ou não detectado");
    delay(600);
  }

  log_.warn("Tempo esgotado aguardando SIM card");
  return false;
}

bool SimMonitor::detectConfirmedRemoval() {
  if (millis() - lastPoll_ < cfg::kSimPollIntervalMs) return removalLatched_;

  lastPoll_ = millis();
  int simStatus = status();

  if (isAbsent(simStatus)) {
    absentCount_++;
    readyCount_ = 0;
    log_.warn("Leitura SIM para remoção: " + toString(simStatus) + " | contador=" + String(absentCount_) + "/" +
              String(cfg::kSimAbsentConfirmThreshold));

    if (absentCount_ >= cfg::kSimAbsentConfirmThreshold) {
      if (!removalLatched_) log_.err("Remoção do SIM confirmada");
      removalLatched_ = true;
      return true;
    }
  } else {
    absentCount_ = 0;
    if (removalLatched_) log_.info("Leitura SIM voltou a READY, aguardando confirmação de retorno");
  }
  return removalLatched_;
}

bool SimMonitor::detectConfirmedReady() {
  if (millis() - lastPoll_ < cfg::kSimPollIntervalMs) {
    return !removalLatched_ && readyCount_ >= cfg::kSimReadyConfirmThreshold;
  }

  lastPoll_ = millis();
  int simStatus = status();

  if (isOperational(simStatus)) {
    readyCount_++;
    absentCount_ = 0;
    log_.info("Leitura SIM para retorno: " + toString(simStatus) + " | contador=" + String(readyCount_) + "/" +
              String(cfg::kSimReadyConfirmThreshold));

    if (readyCount_ >= cfg::kSimReadyConfirmThreshold) {
      if (removalLatched_) log_.ok("Retorno do SIM confirmado");
      removalLatched_ = false;
      return true;
    }
  } else {
    readyCount_ = 0;
  }
  return false;
}

void SimMonitor::resetDebounce() {
  absentCount_ = 0;
  readyCount_ = 0;
  removalLatched_ = false;
}
