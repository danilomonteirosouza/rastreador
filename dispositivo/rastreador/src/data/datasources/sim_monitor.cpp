#include "sim_monitor.h"

#include "../../core/config/app_config.h"

String SimMonitor::toString(int status) {
  switch (status) {
    case kUnknown: return "UNKNOWN/NOT READY";
    case kAbsent: return "SIM ABSENT";
    case kPinRequired: return "PIN REQUIRED";
    case kReady: return "SIM READY";
    case kPukRequired: return "PUK REQUIRED";
    default: return "STATUS " + String(status);
  }
}

int SimMonitor::status() {
  String resp;
  if (!modem_.sendOk("AT+CPIN?", 1200, &resp)) {
    log_.warn("Failed to query the SIM state with AT+CPIN?");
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
  log_.step("SIM CHECK");
  unsigned long start = millis();
  int lastStatus = -1;

  while (millis() - start < timeoutMs) {
    int simStatus = status();
    if (simStatus != lastStatus) {
      log_.info("SIM status: " + toString(simStatus));
      lastStatus = simStatus;
    }
    if (simStatus == kReady) {
      log_.ok("SIM card ready");
      return true;
    }
    if (simStatus == kPinRequired) log_.err("SIM locked by PIN");
    if (simStatus == kAbsent) log_.warn("SIM absent or not detected");
    delay(600);
  }

  log_.warn("Timed out waiting for the SIM card");
  return false;
}

bool SimMonitor::detectConfirmedRemoval() {
  if (millis() - lastPoll_ < cfg::kSimPollIntervalMs) return removalLatched_;

  lastPoll_ = millis();
  int simStatus = status();

  if (isAbsent(simStatus)) {
    absentCount_++;
    readyCount_ = 0;
    log_.warn("SIM removal reading: " + toString(simStatus) + " | count=" + String(absentCount_) + "/" +
              String(cfg::kSimAbsentConfirmThreshold));
    if (absentCount_ >= cfg::kSimAbsentConfirmThreshold) {
      if (!removalLatched_) log_.err("SIM removal confirmed");
      removalLatched_ = true;
      return true;
    }
  } else {
    absentCount_ = 0;
    if (removalLatched_) log_.info("SIM reading back to READY, waiting for confirmation");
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
    log_.info("SIM return reading: " + toString(simStatus) + " | count=" + String(readyCount_) + "/" +
              String(cfg::kSimReadyConfirmThreshold));
    if (readyCount_ >= cfg::kSimReadyConfirmThreshold) {
      if (removalLatched_) log_.ok("SIM return confirmed");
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
