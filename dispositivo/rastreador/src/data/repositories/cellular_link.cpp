#include "cellular_link.h"

String CellularLink::regToString(int reg) {
  switch (reg) {
    case 0: return "NOT_REGISTERED";
    case 1: return "REGISTERED_HOME";
    case 2: return "SEARCHING";
    case 3: return "REGISTRATION_DENIED";
    case 4: return "UNKNOWN";
    case 5: return "REGISTERED_ROAMING";
    default: return "REG=" + String(reg);
  }
}

String CellularLink::csqToDbm(int csq) {
  if (csq == 99) return "unknown";
  return String(-113 + (2 * csq)) + " dBm";
}

void CellularLink::disconnect() {
  log_.info("Closing the previous mobile data session");
  modem_.gsm().gprsDisconnect();
  delay(1000);
}

void CellularLink::logDiagnostics() {
  int simStatus = sim_.status();
  int16_t csq = modem_.gsm().getSignalQuality();
  int reg = modem_.gsm().getRegistrationStatus();
  log_.info("SIM: " + SimMonitor::toString(simStatus));
  log_.info("CSQ: " + String(csq) + " (" + csqToDbm(csq) + ")");
  log_.info("Registration: " + regToString(reg));
}

bool CellularLink::isHealthy() {
  int simStatus = sim_.status();
  if (simStatus != SimMonitor::kReady) {
    log_.err("SIM removed or invalid during 4G operation");
    return false;
  }
  int reg = modem_.gsm().getRegistrationStatus();
  bool gprs = modem_.gsm().isGprsConnected();
  log_.info("4G health -> SIM=" + SimMonitor::toString(simStatus) + " | Registration=" + regToString(reg) +
            " | GPRS=" + String(gprs ? "CONNECTED" : "DISCONNECTED"));
  return (reg == 1 || reg == 5) && gprs;
}

bool CellularLink::configureRadioBeforeRegistration() {
  log_.step("RADIO SETUP");
  bool ok = true;

  if (!modem_.sendOk("AT+CFUN=1", 3000)) {
    log_.warn("AT+CFUN=1 without OK");
    ok = false;
  }
  delay(800);

  if (!modem_.sendOk("AT+CREG=2", 1500)) log_.warn("AT+CREG=2 not confirmed");
  if (!modem_.sendOk("AT+CGREG=2", 1500)) log_.warn("AT+CGREG=2 not confirmed");
  if (!modem_.sendOk("AT+CEREG=2", 1500)) log_.warn("AT+CEREG=2 not confirmed");
  if (!modem_.sendOk("AT+CNMP=2", 1500)) log_.warn("AT+CNMP=2 not accepted by this firmware");

  modem_.sendOk("AT+CFUN?", 1500);
  modem_.sendOk("AT+CNMP?", 1500);
  modem_.sendOk("AT+COPS?", 2500);
  return ok;
}

bool CellularLink::forceAutomaticOperatorSelection() {
  log_.step("OPERATOR SELECTION");
  log_.info("Requesting automatic operator selection");
  bool ok = modem_.sendOk("AT+COPS=0", 15000);
  if (!ok) log_.warn("AT+COPS=0 without OK. Continuing with extra diagnostics.");
  delay(1500);
  modem_.sendOk("AT+COPS?", 2500);
  return ok;
}

bool CellularLink::cleanNetworkStateBeforeApn() {
  log_.step("NETWORK STATE CLEANUP");
  bool anyOk = false;

  disconnect();

  if (modem_.sendOk("AT+CGATT=0", 8000)) {
    log_.ok("Packet detach done");
    anyOk = true;
  } else {
    log_.warn("AT+CGATT=0 not confirmed");
  }

  if (modem_.sendOk("AT+CGACT=0,1", 5000)) {
    log_.ok("PDP context CID 1 deactivated");
    anyOk = true;
  } else {
    log_.warn("AT+CGACT=0,1 not confirmed");
  }

  if (modem_.sendOk("AT+COPS=2", 15000)) {
    log_.ok("Deregistration requested");
    anyOk = true;
  } else {
    log_.warn("AT+COPS=2 not confirmed");
  }

  delay(1200);
  modem_.sendOk("AT+CGATT?", 1200);
  modem_.sendOk("AT+CGACT?", 2000);
  modem_.sendOk("AT+COPS?", 2500);
  modem_.sendOk("AT+CGPADDR", 2000);
  return anyOk;
}

bool CellularLink::reattachPacketDomain() {
  log_.step("PACKET REATTACH");
  if (!modem_.sendOk("AT+CGATT=1", 10000)) {
    log_.warn("AT+CGATT=1 without OK");
    modem_.sendOk("AT+CGATT?", 1500);
    return false;
  }
  delay(1500);
  modem_.sendOk("AT+CGATT?", 1500);
  return true;
}

bool CellularLink::recoverRadioFromUnknownSignal() {
  log_.step("RADIO RECOVERY (CSQ=99)");
  bool ok = true;
  log_.warn("Persistent CSQ=99. Restarting the radio stack.");

  if (!modem_.sendOk("AT+CFUN=0", 5000)) {
    log_.warn("AT+CFUN=0 not confirmed");
    ok = false;
  }
  delay(2500);

  if (!modem_.sendOk("AT+CFUN=1", 8000)) {
    log_.warn("AT+CFUN=1 not confirmed");
    ok = false;
  }
  delay(4000);

  forceAutomaticOperatorSelection();
  return ok;
}

bool CellularLink::waitForRegistration(unsigned long timeoutMs) {
  log_.step("MOBILE NETWORK REGISTRATION");

  if (sim_.status() != SimMonitor::kReady) {
    log_.warn("4G registration aborted. SIM is not ready.");
    return false;
  }

  configureRadioBeforeRegistration();
  forceAutomaticOperatorSelection();

  unsigned long start = millis();
  int csq99Count = 0;
  int lastReg = -999;
  int lastCsq = -999;

  while (millis() - start < timeoutMs) {
    if (priority_.isActive()) {
      log_.warn("Network registration paused by MQTT priority");
      return false;
    }

    if (sim_.status() != SimMonitor::kReady) {
      log_.err("SIM stopped being ready during registration");
      return false;
    }

    int16_t csq = modem_.gsm().getSignalQuality();
    int reg = modem_.gsm().getRegistrationStatus();

    if (csq != lastCsq || reg != lastReg) {
      log_.info("Signal CSQ=" + String(csq) + " (" + csqToDbm(csq) + ")" + " | Registration=" + regToString(reg));
      lastCsq = csq;
      lastReg = reg;
    }

    if (reg == 1 || reg == 5) {
      log_.ok("Mobile network registration done");
      logDiagnostics();
      modem_.sendOk("AT+COPS?", 2500);
      return true;
    }

    if (csq == 99) {
      csq99Count++;
      log_.warn("CSQ=99 detected (" + String(csq99Count) + "x in a row)");
      if (csq99Count >= 3) {
        recoverRadioFromUnknownSignal();
        csq99Count = 0;
        delay(1500);
      }
    } else {
      csq99Count = 0;
    }

    if (reg == 3) {
      log_.warn("Registration denied. Forcing a new automatic operator selection.");
      forceAutomaticOperatorSelection();
    }

    delay(1500);
  }

  log_.err("Mobile network registration failed");
  return false;
}

bool CellularLink::connectWithApn(const cfg::ApnConfig& apn) {
  if (priority_.isActive()) {
    log_.warn("4G attempt paused by MQTT priority");
    return false;
  }

  int simStatus = sim_.status();
  if (simStatus != SimMonitor::kReady) {
    log_.warn("4G attempt aborted. Invalid SIM: " + SimMonitor::toString(simStatus));
    return false;
  }

  log_.step("4G ATTEMPT - " + String(apn.carrier));
  log_.info("APN: " + String(apn.apn));
  log_.info("APN user: " + String(apn.user));

  cleanNetworkStateBeforeApn();

  if (priority_.isActive()) {
    log_.warn("4G bring-up paused by MQTT priority");
    return false;
  }

  if (!waitForRegistration(45000UL)) {
    log_.err("Network registration failed before APN " + String(apn.carrier));
    return false;
  }

  if (priority_.isActive()) {
    log_.warn("GPRS connection paused by MQTT priority");
    return false;
  }

  log_.step("PRE-APN");
  disconnect();
  modem_.sendOk("AT+CGACT=0,1", 5000);
  reattachPacketDomain();
  modem_.sendOk("AT+CGATT?", 1500);
  modem_.sendOk("AT+CGACT?", 2000);

  log_.info("Opening the mobile data context");
  if (!modem_.gsm().gprsConnect(apn.apn, apn.user, apn.pass)) {
    log_.err("gprsConnect() failed for " + String(apn.carrier));
    logDiagnostics();
    return false;
  }

  delay(3000);

  if (priority_.isActive()) {
    log_.warn("Post-4G steps paused by MQTT priority");
    return false;
  }

  if (!modem_.gsm().isGprsConnected()) {
    log_.err("Mobile data did not stay up on " + String(apn.carrier));
    logDiagnostics();
    return false;
  }

  String ip = modem_.gsm().getLocalIP();
  if (ip.length() == 0) ip = "IP not available";

  log_.ok("4G connection up on " + String(apn.carrier));
  log_.info("GSM IP: " + ip);
  modem_.sendOk("AT+CGATT?");
  modem_.sendOk("AT+CGACT?", 2000);
  modem_.sendOk("AT+CGPADDR", 2000);
  modem_.sendOk("AT+COPS?", 2500);

  state_.useGsm();
  sim_.resetDebounce();
  return true;
}

bool CellularLink::connect() {
  if (priority_.isActive()) {
    log_.warn("4G sequence paused by MQTT priority");
    return false;
  }

  int simStatus = sim_.status();
  if (simStatus != SimMonitor::kReady) {
    log_.warn("4G sequence aborted. SIM not ready: " + SimMonitor::toString(simStatus));
    return false;
  }

  log_.step("CARRIER SEQUENCE");

  for (int i = 0; i < cfg::kApnCount; i++) {
    if (priority_.isActive()) {
      log_.warn("Carrier switching paused by MQTT priority");
      return false;
    }
    if (connectWithApn(cfg::kApns[i])) return true;
    log_.warn("Failed on " + String(cfg::kApns[i].carrier) + ". Moving to the next option.");
  }

  log_.err("Every 4G attempt failed");
  return false;
}
