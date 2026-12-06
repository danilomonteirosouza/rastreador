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

const cfg::ApnConfig* CellularLink::findApnForImsi(const String& imsi) {
  if (imsi.length() < 5) return nullptr;
  String plmn = imsi.substring(0, 5);
  for (int i = 0; i < cfg::kApnCount; i++) {
    String list = "," + String(cfg::kApns[i].plmns) + ",";
    if (list.indexOf("," + plmn + ",") >= 0) return &cfg::kApns[i];
  }
  return nullptr;
}

String CellularLink::readImsi() {
  // Parsed from the raw answer: the modem echoes commands, so the IMSI is the
  // first run of 6+ digits after the echoed "AT+CIMI".
  for (int tryNo = 0; tryNo < 3; tryNo++) {
    String resp;
    modem_.sendOk("AT+CIMI", 3000, &resp);
    int from = resp.indexOf("CIMI");
    from = from >= 0 ? from + 4 : 0;
    String digits;
    for (unsigned int i = from; i < resp.length(); i++) {
      char ch = resp[i];
      if (ch >= '0' && ch <= '9') {
        digits += ch;
      } else if (digits.length() >= 6) {
        break;
      } else {
        digits = "";
      }
    }
    if (digits.length() >= 6) return digits;
    delay(500);
  }
  return "";
}

void CellularLink::recordAttempt(const String& attempt, const String& detail) {
  last_.attempt = attempt;
  last_.detail = detail;
}

String CellularLink::currentOperator() {
  String resp;
  if (!modem_.sendOk("AT+COPS?", 2500, &resp)) return "";
  int q1 = resp.indexOf('"');
  int q2 = q1 >= 0 ? resp.indexOf('"', q1 + 1) : -1;
  return (q1 >= 0 && q2 > q1) ? resp.substring(q1 + 1, q2) : "";
}

LinkStatus CellularLink::status() {
  LinkStatus s = last_;
  int sim = sim_.status();
  if (sim != SimMonitor::kReady) {
    s.attempt = "no_sim";
    s.detail = "SIM " + SimMonitor::toString(sim);
    return s;
  }
  int16_t csq = modem_.gsm().getSignalQuality();
  s.hasSignal = csq != 99;
  s.signalDbm = s.hasSignal ? -113 + (2 * csq) : 0;
  int reg = modem_.gsm().getRegistrationStatus();
  s.registration = regToString(reg);
  s.operatorName = currentOperator();
  s.connected = state_.usingGsm && modem_.gsm().isGprsConnected();
  s.ip = s.connected ? modem_.gsm().getLocalIP() : "";
  return s;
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

  // No AT+COPS=2 (deregistration): it forces a full network rescan and the
  // modem may take longer than the command timeout to answer.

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
  unsigned long noSignalSince = 0;  // 0 = signal seen (or not measured yet)
  unsigned long lastNoSignalLog = 0;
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

    // No signal: let the modem scan; restart the radio only after a long stretch.
    if (csq == 99) {
      unsigned long now = millis();
      if (noSignalSince == 0) noSignalSince = now;
      unsigned long silent = now - noSignalSince;
      if (now - lastNoSignalLog >= 10000UL) {
        log_.warn("No signal yet (CSQ=99) for " + String(silent / 1000) + " s. Modem still scanning.");
        lastNoSignalLog = now;
      }
      if (silent >= cfg::kRadioRecoveryAfterMs) {
        recoverRadioFromUnknownSignal();
        noSignalSince = 0;
      }
    } else {
      noSignalSince = 0;
    }

    if (reg == 3) {
      log_.warn("Registration denied. Forcing a new automatic operator selection.");
      forceAutomaticOperatorSelection();
    }

    delay(cfg::kRegistrationPollMs);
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
  last_.apn = apn.apn;
  if (last_.name.length() == 0) last_.name = apn.carrier;
  log_.info("APN: " + String(apn.apn));
  log_.info("APN user: " + String(apn.user));

  cleanNetworkStateBeforeApn();

  if (priority_.isActive()) {
    log_.warn("4G bring-up paused by MQTT priority");
    return false;
  }

  if (!waitForRegistration(cfg::kRegistrationTimeoutMs)) {
    log_.err("Network registration failed before APN " + String(apn.carrier));
    int16_t csq = modem_.gsm().getSignalQuality();
    recordAttempt("failed", csq == 99 ? "no network registration: no signal (CSQ=99)"
                                      : "no network registration (CSQ=" + String(csq) + ")");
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
    recordAttempt("failed", "registered, but the data session (APN) was refused");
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
    recordAttempt("failed", "data session dropped right after opening");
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
  recordAttempt("connected", "");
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
    recordAttempt("no_sim", "SIM " + SimMonitor::toString(simStatus));
    return false;
  }

  log_.step("CARRIER SELECTION");
  String imsi = readImsi();
  if (settings_.apn.length()) {  // APN set in the app overrides the automatic choice
    const cfg::ApnConfig custom{"CUSTOM", settings_.apn.c_str(), settings_.apnUser.c_str(), settings_.apnPass.c_str(), ""};
    last_ = LinkStatus();
    last_.code = imsi.substring(0, 5);
    last_.name = "APN " + settings_.apn;
    log_.info("Using the APN set in the app: " + settings_.apn);
    if (connectWithApn(custom)) return true;
    log_.err("4G attempt failed with the APN set in the app");
    return false;
  }
  const cfg::ApnConfig* match = findApnForImsi(imsi);
  last_ = LinkStatus();
  last_.code = imsi.substring(0, 5);
  if (match != nullptr) {
    last_.name = match->carrier;
    log_.ok("SIM carrier: " + String(match->carrier) + " (MCC+MNC " + imsi.substring(0, 5) + ")");
    if (connectWithApn(*match)) return true;
    log_.err("4G attempt failed on " + String(match->carrier));
    return false;
  }
  log_.warn("Unknown SIM carrier (IMSI prefix '" + imsi.substring(0, 5) + "'). Trying every APN.");
  last_.name = "UNKNOWN";

  for (int i = 0; i < cfg::kApnCount; i++) {
    if (priority_.isActive()) {
      log_.warn("Carrier switching paused by MQTT priority");
      return false;
    }
    if (connectWithApn(cfg::kApns[i])) return true;
    log_.warn("Failed on " + String(cfg::kApns[i].carrier) + ". Moving to the next option.");
  }

  log_.err("Every 4G attempt failed");
  last_.name = "UNKNOWN";
  last_.apn = "";
  recordAttempt("unknown_carrier", "unknown SIM carrier; every APN failed");
  return false;
}
