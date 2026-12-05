#include "cellular_link.h"

String CellularLink::regToString(int reg) {
  switch (reg) {
    case 0: return "NAO REGISTRADO";
    case 1: return "REGISTRADO_HOME";
    case 2: return "PROCURANDO_REDE";
    case 3: return "REGISTRO_NEGADO";
    case 4: return "STATUS_DESCONHECIDO";
    case 5: return "REGISTRADO_ROAMING";
    default: return "REG=" + String(reg);
  }
}

String CellularLink::csqToDbm(int csq) {
  if (csq == 99) return "desconhecido";
  return String(-113 + (2 * csq)) + " dBm";
}

void CellularLink::disconnect() {
  log_.info("Desativando sessão de dados móveis anterior");
  modem_.gsm().gprsDisconnect();
  delay(1000);
}

void CellularLink::logSnapshot() {
  int simStatus = sim_.status();
  int16_t csq = modem_.gsm().getSignalQuality();
  int reg = modem_.gsm().getRegistrationStatus();
  log_.info("SIM: " + SimMonitor::toString(simStatus));
  log_.info("CSQ: " + String(csq) + " (" + csqToDbm(csq) + ")");
  log_.info("Registro: " + regToString(reg));
}

bool CellularLink::isHealthy() {
  int simStatus = sim_.status();
  if (simStatus != SimMonitor::kReady) {
    log_.err("SIM removido ou inválido durante operação 4G");
    return false;
  }

  int reg = modem_.gsm().getRegistrationStatus();
  bool gprs = modem_.gsm().isGprsConnected();
  log_.info("Saúde 4G -> SIM=" + SimMonitor::toString(simStatus) + " | Registro=" + regToString(reg) +
            " | GPRS=" + String(gprs ? "CONECTADO" : "DESCONECTADO"));
  return (reg == 1 || reg == 5) && gprs;
}

bool CellularLink::configureRadioBeforeRegistration() {
  log_.step("PREPARO DO RADIO");
  bool ok = true;

  if (!modem_.sendOk("AT+CFUN=1", 3000)) {
    log_.warn("AT+CFUN=1 sem confirmação de OK");
    ok = false;
  }
  delay(800);

  if (!modem_.sendOk("AT+CREG=2", 1500)) log_.warn("AT+CREG=2 não confirmado");
  if (!modem_.sendOk("AT+CGREG=2", 1500)) log_.warn("AT+CGREG=2 não confirmado");
  if (!modem_.sendOk("AT+CEREG=2", 1500)) log_.warn("AT+CEREG=2 não confirmado");
  if (!modem_.sendOk("AT+CNMP=2", 1500)) log_.warn("AT+CNMP=2 não aceito por este firmware");

  modem_.sendOk("AT+CFUN?", 1500);
  modem_.sendOk("AT+CNMP?", 1500);
  modem_.sendOk("AT+COPS?", 2500);
  return ok;
}

bool CellularLink::forceAutomaticOperatorSelection() {
  log_.step("SELECAO DE OPERADORA");
  log_.info("Solicitando seleção automática de operadora");
  bool ok = modem_.sendOk("AT+COPS=0", 15000);
  if (!ok) log_.warn("AT+COPS=0 sem OK. O fluxo seguirá com diagnóstico extra.");
  delay(1500);
  modem_.sendOk("AT+COPS?", 2500);
  return ok;
}

bool CellularLink::cleanNetworkStateBeforeApn() {
  log_.step("LIMPEZA DE ESTADO DE REDE");
  bool anyOk = false;

  disconnect();

  if (modem_.sendOk("AT+CGATT=0", 8000)) {
    log_.ok("Detach de pacote executado");
    anyOk = true;
  } else {
    log_.warn("AT+CGATT=0 sem confirmação");
  }

  if (modem_.sendOk("AT+CGACT=0,1", 5000)) {
    log_.ok("PDP context CID 1 desativado");
    anyOk = true;
  } else {
    log_.warn("AT+CGACT=0,1 sem confirmação");
  }

  if (modem_.sendOk("AT+COPS=2", 15000)) {
    log_.ok("Deregister solicitado");
    anyOk = true;
  } else {
    log_.warn("AT+COPS=2 sem confirmação");
  }

  delay(1200);
  modem_.sendOk("AT+CGATT?", 1200);
  modem_.sendOk("AT+CGACT?", 2000);
  modem_.sendOk("AT+COPS?", 2500);
  modem_.sendOk("AT+CGPADDR", 2000);
  return anyOk;
}

bool CellularLink::reattachPacketDomain() {
  log_.step("REATTACH DE PACOTE");
  if (!modem_.sendOk("AT+CGATT=1", 10000)) {
    log_.warn("AT+CGATT=1 sem confirmação de OK");
    modem_.sendOk("AT+CGATT?", 1500);
    return false;
  }
  delay(1500);
  modem_.sendOk("AT+CGATT?", 1500);
  return true;
}

bool CellularLink::recoverRadioFromUnknownSignal() {
  log_.step("RECUPERACAO DO RADIO POR CSQ=99");
  bool ok = true;
  log_.warn("CSQ=99 persistente. Reiniciando pilha de rádio.");

  if (!modem_.sendOk("AT+CFUN=0", 5000)) {
    log_.warn("AT+CFUN=0 sem confirmação");
    ok = false;
  }
  delay(2500);

  if (!modem_.sendOk("AT+CFUN=1", 8000)) {
    log_.warn("AT+CFUN=1 sem confirmação");
    ok = false;
  }
  delay(4000);

  forceAutomaticOperatorSelection();
  return ok;
}

bool CellularLink::waitForRegistration(unsigned long timeoutMs) {
  log_.step("REGISTRO NA REDE MOVEL");

  if (sim_.status() != SimMonitor::kReady) {
    log_.warn("Registro 4G abortado. SIM não está pronto.");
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
      log_.warn("Registro na rede pausado por prioridade MQTT");
      return false;
    }

    if (sim_.status() != SimMonitor::kReady) {
      log_.err("SIM deixou de estar pronto durante o registro da rede");
      return false;
    }

    int16_t csq = modem_.gsm().getSignalQuality();
    int reg = modem_.gsm().getRegistrationStatus();

    if (csq != lastCsq || reg != lastReg) {
      log_.info("Sinal CSQ=" + String(csq) + " (" + csqToDbm(csq) + ")" + " | Registro=" + regToString(reg));
      lastCsq = csq;
      lastReg = reg;
    }

    if (reg == 1 || reg == 5) {
      log_.ok("Registro na rede móvel concluído");
      logSnapshot();
      modem_.sendOk("AT+COPS?", 2500);
      return true;
    }

    if (csq == 99) {
      csq99Count++;
      log_.warn("CSQ=99 detectado (" + String(csq99Count) + "x em sequência)");
      if (csq99Count >= 3) {
        recoverRadioFromUnknownSignal();
        csq99Count = 0;
        delay(1500);
      }
    } else {
      csq99Count = 0;
    }

    if (reg == 3) {
      log_.warn("Registro negado. Forçando nova seleção automática de operadora.");
      forceAutomaticOperatorSelection();
    }

    delay(1500);
  }

  log_.err("Falha no registro da rede móvel");
  return false;
}

bool CellularLink::connectWithApn(const cfg::ApnConfig& apn) {
  if (priority_.isActive()) {
    log_.warn("Tentativa 4G pausada por prioridade MQTT");
    return false;
  }

  int simStatus = sim_.status();
  if (simStatus != SimMonitor::kReady) {
    log_.warn("Tentativa 4G abortada. SIM inválido: " + SimMonitor::toString(simStatus));
    return false;
  }

  log_.step("TENTATIVA 4G - " + String(apn.operadora));
  log_.info("APN: " + String(apn.apn));
  log_.info("Usuário APN: " + String(apn.user));

  cleanNetworkStateBeforeApn();

  if (priority_.isActive()) {
    log_.warn("Abertura de 4G pausada por prioridade MQTT");
    return false;
  }

  if (!waitForRegistration(45000UL)) {
    log_.err("Registro de rede falhou antes da APN " + String(apn.operadora));
    return false;
  }

  if (priority_.isActive()) {
    log_.warn("Conexão GPRS pausada por prioridade MQTT");
    return false;
  }

  log_.step("PRE-APN");
  disconnect();
  modem_.sendOk("AT+CGACT=0,1", 5000);
  reattachPacketDomain();
  modem_.sendOk("AT+CGATT?", 1500);
  modem_.sendOk("AT+CGACT?", 2000);

  log_.info("Abrindo contexto de dados móveis");
  if (!modem_.gsm().gprsConnect(apn.apn, apn.user, apn.pass)) {
    log_.err("Falha no gprsConnect() para " + String(apn.operadora));
    logSnapshot();
    return false;
  }

  delay(3000);

  if (priority_.isActive()) {
    log_.warn("Pós-conexão 4G pausada por prioridade MQTT");
    return false;
  }

  if (!modem_.gsm().isGprsConnected()) {
    log_.err("Dados móveis não ficaram ativos em " + String(apn.operadora));
    logSnapshot();
    return false;
  }

  String ip = modem_.gsm().getLocalIP();
  if (ip.length() == 0) ip = "IP não disponível";

  log_.ok("Conexão 4G ativa em " + String(apn.operadora));
  log_.info("IP GSM: " + ip);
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
    log_.warn("Sequência 4G pausada por prioridade MQTT");
    return false;
  }

  int simStatus = sim_.status();
  if (simStatus != SimMonitor::kReady) {
    log_.warn("Sequência 4G abortada. SIM não pronto: " + SimMonitor::toString(simStatus));
    return false;
  }

  log_.step("SEQUENCIA DE OPERADORAS");

  for (int i = 0; i < cfg::kApnCount; i++) {
    if (priority_.isActive()) {
      log_.warn("Troca de operadora pausada por prioridade MQTT");
      return false;
    }
    if (connectWithApn(cfg::kApns[i])) return true;
    log_.warn("Falhou em " + String(cfg::kApns[i].operadora) + ". Indo para a próxima opção.");
  }

  log_.err("Todas as tentativas de 4G falharam");
  return false;
}
