#include "modem_mqtt_transport.h"

#include "../config/app_config.h"
#include "../config/root_ca.h"

String deviceClientId() {
  String id = cfg::kClientIdPrefix;
  id += String((uint32_t)ESP.getEfuseMac(), HEX);
  return id;
}

// ---------------------------------------------------------------- certificado

bool ModemMqttTransport::hasCertificate(const String& filename) {
  String resp;
  if (!modem_.sendOk("AT+CCERTLIST", 10000, &resp)) {
    log_.warn("AT+CCERTLIST falhou");
    return false;
  }
  return resp.indexOf(filename) >= 0;
}

bool ModemMqttTransport::uploadCertificate(const String& filename, const char* pem) {
  String body = String(pem);
  int len = body.length();

  log_.step("UPLOAD DO CERTIFICADO");
  log_.info("Arquivo: " + filename);
  log_.info("Tamanho: " + String(len) + " bytes");

  if (!modem_.sendPrompt("AT+CCERTDOWN=\"" + filename + "\"," + String(len), 15000)) {
    log_.err("Falha ao abrir upload de certificado");
    return false;
  }

  String resp;
  modem_.write(body.c_str(), len);
  if (!modem_.waitFor(resp, 120000, "OK", "ERROR")) {
    log_.err("Timeout no upload do certificado");
    return false;
  }
  log_.info("CCERTDOWN => " + flattenAtResponse(resp));

  if (resp.indexOf("OK") >= 0) {
    log_.ok("Certificado enviado ao modem");
    return true;
  }
  log_.err("Upload do certificado falhou");
  return false;
}

bool ModemMqttTransport::ensureRootCertificate() {
  if (certReady_) return true;

  if (hasCertificate(cfg::kModemCaFilename)) {
    log_.ok("Root CA já existe no modem");
    certReady_ = true;
    return true;
  }
  if (!uploadCertificate(cfg::kModemCaFilename, kRootCa)) return false;
  if (!hasCertificate(cfg::kModemCaFilename)) {
    log_.err("Certificado não apareceu em CCERTLIST após upload");
    return false;
  }
  certReady_ = true;
  log_.ok("Root CA pronta no modem");
  return true;
}

// ---------------------------------------------------------------- sessão

void ModemMqttTransport::prepare() {
  log_.step("PREPARO DO CLIENTE MQTT GSM");
  log_.info("Broker GSM: " + String(cfg::kMqttServer) + ":" + String(cfg::kMqttPort));
}

void ModemMqttTransport::stop() {
  modem_.sendOk("AT+CMQTTDISC=0,120", 15000);
  modem_.sendOk("AT+CMQTTREL=0", 5000);
  modem_.sendOk("AT+CMQTTSTOP", 10000);
  connected_ = false;
  clientAcquired_ = false;
  serviceStarted_ = false;
}

bool ModemMqttTransport::configureTls() {
  log_.step("CONFIGURACAO TLS DO MODEM");
  if (!ensureRootCertificate()) {
    log_.err("Root CA indisponível no modem");
    return false;
  }
  if (!modem_.sendOk("AT+CSSLCFG=\"sslversion\",0,4", 5000)) return false;
  if (!modem_.sendOk("AT+CSSLCFG=\"authmode\",0,1", 5000)) return false;
  if (!modem_.sendOk("AT+CSSLCFG=\"ignorelocaltime\",0,1", 5000)) return false;
  if (!modem_.sendOk("AT+CSSLCFG=\"enableSNI\",0,1", 5000)) return false;
  if (!modem_.sendOk("AT+CSSLCFG=\"cacert\",0,\"" + String(cfg::kModemCaFilename) + "\"", 5000)) return false;
  log_.ok("Contexto TLS configurado");
  return true;
}

bool ModemMqttTransport::startService() {
  log_.step("START DO SERVICO MQTT(S)");
  modem_.sendOk("AT+CMQTTSTOP", 5000);

  String resp;
  if (!modem_.sendOk("AT+CMQTTSTART", 15000, &resp)) {
    if (resp.indexOf("+CMQTTSTART: 23") >= 0 || resp.indexOf("+CMQTTSTART: 0") >= 0) {
      log_.warn("Serviço MQTT já estava ativo");
    } else {
      log_.err("Falha em AT+CMQTTSTART");
      return false;
    }
  }
  serviceStarted_ = true;
  log_.ok("Serviço MQTT(S) ativo");
  return true;
}

bool ModemMqttTransport::acquireClient(const String& clientId) {
  log_.step("AQUISICAO DO CLIENTE MQTT");
  modem_.sendOk("AT+CMQTTREL=0", 3000);

  if (!modem_.sendOk("AT+CMQTTACCQ=0,\"" + clientId + "\",1", 8000)) {
    log_.err("Falha em AT+CMQTTACCQ");
    return false;
  }
  if (!modem_.sendOk("AT+CMQTTSSLCFG=0,0", 5000)) {
    log_.err("Falha em AT+CMQTTSSLCFG");
    return false;
  }
  clientAcquired_ = true;
  log_.ok("Cliente MQTT(S) adquirido");
  return true;
}

bool ModemMqttTransport::waitResult(String& resp, const String& urc, uint32_t timeoutMs, const String& okLog) {
  const String success = "+" + urc + ": 0,0";
  const String anyResult = "+" + urc + ": 0,";
  unsigned long start = millis();

  while (millis() - start < timeoutMs) {
    modem_.drainInto(resp);

    if (resp.indexOf(success) >= 0) {
      log_.ok(okLog);
      return true;
    }
    if (resp.indexOf(anyResult) >= 0 && resp.indexOf(success) < 0) {
      log_.err(urc + " retornou erro: " + flattenAtResponse(resp));
      return false;
    }
    modem_.idle();
  }
  log_.err("Timeout aguardando +" + urc);
  return false;
}

bool ModemMqttTransport::connectBroker(const String& clientId) {
  log_.step("CONEXAO MQTT(S) NO MODEM");

  if (!state_.usingGsm) {
    log_.err("Sem 4G ativo para MQTT(S)");
    return false;
  }
  if (!configureTls()) return false;
  if (!startService()) return false;
  if (!acquireClient(clientId)) return false;

  String server = "tcp://" + String(cfg::kMqttServer) + ":" + String(cfg::kMqttPort);
  String prefix = "AT+CMQTTCONNECT=0,\"" + server + "\",60,1,\"" + String(cfg::kMqttUser) + "\",\"";
  String cmd = prefix + String(cfg::kMqttPassword) + "\"";
  String shown = prefix + "********\"";  // a senha não vai para o log serial

  String resp;
  if (!modem_.sendOkMasked(cmd, shown, 30000, &resp)) {
    log_.err("Falha ao enviar AT+CMQTTCONNECT");
    return false;
  }
  connected_ = waitResult(resp, "CMQTTCONNECT", 30000, "MQTT(S) conectado ao HiveMQ Cloud");
  return connected_;
}

bool ModemMqttTransport::publish(const String& topic, const String& payload, int qos, int timeoutSec,
                                 bool retained) {
  if (!connected_) {
    log_.err("MQTT(S) GSM indisponível para publish");
    return false;
  }

  log_.info("Publicando tópico: " + topic);
  log_.info("Payload: " + payload);

  if (!modem_.sendPrompt("AT+CMQTTTOPIC=0," + String(topic.length()), 5000)) {
    log_.err("Falha em AT+CMQTTTOPIC");
    return false;
  }
  if (!modem_.sendRaw(topic, 5000)) {
    log_.err("Falha ao enviar topic");
    return false;
  }
  if (!modem_.sendPrompt("AT+CMQTTPAYLOAD=0," + String(payload.length()), 5000)) {
    log_.err("Falha em AT+CMQTTPAYLOAD");
    return false;
  }
  if (!modem_.sendRaw(payload, 5000)) {
    log_.err("Falha ao enviar payload");
    return false;
  }

  String resp;
  String cmd = "AT+CMQTTPUB=0," + String(qos) + "," + String(timeoutSec) + "," + String(retained ? 1 : 0);
  if (!modem_.sendOk(cmd, 10000, &resp)) {
    log_.err("Falha ao publicar");
    return false;
  }
  return waitResult(resp, "CMQTTPUB", 15000, "Mensagem publicada no HiveMQ");
}

bool ModemMqttTransport::subscribe(const String& topic, int qos) {
  if (!connected_) {
    log_.err("MQTT(S) GSM indisponível para subscribe");
    return false;
  }

  log_.info("Assinando tópico: " + topic);

  if (!modem_.sendPrompt("AT+CMQTTSUBTOPIC=0," + String(topic.length()) + "," + String(qos), 5000)) {
    log_.err("Falha em AT+CMQTTSUBTOPIC");
    return false;
  }
  if (!modem_.sendRaw(topic, 5000)) {
    log_.err("Falha ao enviar topic de subscribe");
    return false;
  }

  String resp;
  if (!modem_.sendOk("AT+CMQTTSUB=0", 10000, &resp)) {
    log_.err("Falha ao executar subscribe");
    return false;
  }
  return waitResult(resp, "CMQTTSUB", 15000, "Subscribe realizado");
}

bool ModemMqttTransport::connect() {
  const String clientId = deviceClientId();

  int attempts = 0;
  while (!connected_ && attempts < cfg::kMqttConnectAttempts) {
    attempts++;

    if (priority_.isActive()) {
      log_.warn("Laço de reconexão MQTT GSM pausado por mensagem prioritária");
      return false;
    }

    log_.info("Tentativa MQTT(S) GSM " + String(attempts) + "/" + String(cfg::kMqttConnectAttempts));
    log_.info("ClientID: " + clientId);

    stop();

    if (connectBroker(clientId)) {
      bool helloOk = publish(cfg::kTopicHello, cfg::kHelloMessage, 1, 60, false);
      bool subOk = subscribe(cfg::kTopicCommands, 1);

      if (helloOk) log_.ok("Mensagem inicial publicada");
      else log_.warn("Falha ao publicar mensagem inicial");

      if (subOk) log_.ok("Inscrição no tópico realizada");
      else log_.warn("Falha ao assinar tópico");
      return true;
    }
    delay(1500);
  }

  log_.err("Não foi possível conectar no MQTT(S) via GSM");
  return false;
}

// ---------------------------------------------------------------- recebimento

void ModemMqttTransport::processLine(const String& raw) {
  String line = raw;
  line.trim();
  if (!line.length()) return;

  if (rx_.expectingTopic) {
    rx_.topic += line;
    rx_.expectingTopic = false;
    return;
  }
  if (rx_.expectingPayload) {
    rx_.payload += line;
    rx_.expectingPayload = false;
    return;
  }

  if (line.startsWith("+CMQTTRXSTART:")) {
    rx_.receiving = true;
    rx_.topic = "";
    rx_.payload = "";
    rx_.topicLen = 0;
    rx_.payloadLen = 0;

    int c1 = line.indexOf(',');
    int c2 = line.indexOf(',', c1 + 1);
    if (c1 > 0 && c2 > c1) {
      rx_.topicLen = line.substring(c1 + 1, c2).toInt();
      rx_.payloadLen = line.substring(c2 + 1).toInt();
    }
    log_.info("Recebimento MQTT GSM iniciado. topicLen=" + String(rx_.topicLen) +
              " payloadLen=" + String(rx_.payloadLen));
    return;
  }

  if (line.startsWith("+CMQTTRXTOPIC:")) {
    rx_.expectingTopic = true;
    return;
  }
  if (line.startsWith("+CMQTTRXPAYLOAD:")) {
    rx_.expectingPayload = true;
    return;
  }

  if (line.startsWith("+CMQTTRXEND:")) {
    log_.ok("Recebimento MQTT GSM concluído");
    log_.info("Tópico RX GSM: " + rx_.topic);
    log_.info("Payload RX GSM: " + rx_.payload);

    // Copia antes de limpar: o tratador pode publicar (e reutilizar a serial).
    String topic = rx_.topic;
    String payload = rx_.payload;
    rx_ = RxState();
    if (handler_) handler_(topic, payload);
    return;
  }

  if (line.startsWith("+CMQTTDISC:")) {
    log_.warn("Broker desconectou sessão MQTT GSM: " + line);
    connected_ = false;
  }
}

void ModemMqttTransport::loop() {
  while (modem_.available()) {
    char c = modem_.readChar();
    if (c == '\r') continue;

    if (c == '\n') {
      if (lineBuf_.length()) {
        processLine(lineBuf_);
        lineBuf_ = "";
      }
      continue;
    }

    lineBuf_ += c;
    if (lineBuf_.length() > 2048) lineBuf_ = "";
  }
}
