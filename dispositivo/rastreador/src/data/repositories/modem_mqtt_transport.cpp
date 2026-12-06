#include "modem_mqtt_transport.h"

#include "../../core/config/app_config.h"
#include "../../core/config/root_ca.h"

String deviceClientId() {
  String id = cfg::kClientIdPrefix;
  id += String((uint32_t)ESP.getEfuseMac(), HEX);
  return id;
}

// ---------------------------------------------------------------- certificate

bool ModemMqttTransport::hasCertificate(const String& filename) {
  String resp;
  if (!modem_.sendOk("AT+CCERTLIST", 10000, &resp)) {
    log_.warn("AT+CCERTLIST failed");
    return false;
  }
  return resp.indexOf(filename) >= 0;
}

bool ModemMqttTransport::uploadCertificate(const String& filename, const char* pem) {
  String body = String(pem);
  int len = body.length();

  log_.step("CERTIFICATE UPLOAD");
  log_.info("File: " + filename);
  log_.info("Size: " + String(len) + " bytes");

  if (!modem_.sendPrompt("AT+CCERTDOWN=\"" + filename + "\"," + String(len), 15000)) {
    log_.err("Failed to open the certificate upload");
    return false;
  }

  String resp;
  modem_.write(body.c_str(), len);
  if (!modem_.waitFor(resp, 120000, "OK", "ERROR")) {
    log_.err("Certificate upload timed out");
    return false;
  }
  log_.info("CCERTDOWN => " + flattenAtResponse(resp));

  if (resp.indexOf("OK") >= 0) {
    log_.ok("Certificate sent to the modem");
    return true;
  }
  log_.err("Certificate upload failed");
  return false;
}

bool ModemMqttTransport::ensureRootCertificate() {
  if (certReady_) return true;

  if (hasCertificate(cfg::kModemCaFilename)) {
    log_.ok("Root CA already in the modem");
    certReady_ = true;
    return true;
  }
  if (!uploadCertificate(cfg::kModemCaFilename, kRootCa)) return false;
  if (!hasCertificate(cfg::kModemCaFilename)) {
    log_.err("Certificate missing from CCERTLIST after upload");
    return false;
  }
  certReady_ = true;
  log_.ok("Root CA ready in the modem");
  return true;
}

// ---------------------------------------------------------------- session

void ModemMqttTransport::prepare() {
  log_.step("GSM MQTT CLIENT SETUP");
  log_.info("GSM broker: " + String(cfg::kMqttServer) + ":" + String(cfg::kMqttPort));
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
  log_.step("MODEM TLS SETUP");
  if (!ensureRootCertificate()) {
    log_.err("Root CA unavailable in the modem");
    return false;
  }
  if (!modem_.sendOk("AT+CSSLCFG=\"sslversion\",0,4", 5000)) return false;
  if (!modem_.sendOk("AT+CSSLCFG=\"authmode\",0,1", 5000)) return false;
  if (!modem_.sendOk("AT+CSSLCFG=\"ignorelocaltime\",0,1", 5000)) return false;
  if (!modem_.sendOk("AT+CSSLCFG=\"enableSNI\",0,1", 5000)) return false;
  if (!modem_.sendOk("AT+CSSLCFG=\"cacert\",0,\"" + String(cfg::kModemCaFilename) + "\"", 5000)) return false;
  log_.ok("TLS context configured");
  return true;
}

bool ModemMqttTransport::startService() {
  log_.step("MQTT(S) SERVICE START");
  modem_.sendOk("AT+CMQTTSTOP", 5000);

  String resp;
  if (!modem_.sendOk("AT+CMQTTSTART", 15000, &resp)) {
    if (resp.indexOf("+CMQTTSTART: 23") >= 0 || resp.indexOf("+CMQTTSTART: 0") >= 0) {
      log_.warn("MQTT service was already running");
    } else {
      log_.err("AT+CMQTTSTART failed");
      return false;
    }
  }
  serviceStarted_ = true;
  log_.ok("MQTT(S) service running");
  return true;
}

bool ModemMqttTransport::acquireClient(const String& clientId) {
  log_.step("MQTT CLIENT ACQUISITION");
  modem_.sendOk("AT+CMQTTREL=0", 3000);

  if (!modem_.sendOk("AT+CMQTTACCQ=0,\"" + clientId + "\",1", 8000)) {
    log_.err("AT+CMQTTACCQ failed");
    return false;
  }
  if (!modem_.sendOk("AT+CMQTTSSLCFG=0,0", 5000)) {
    log_.err("AT+CMQTTSSLCFG failed");
    return false;
  }
  clientAcquired_ = true;
  log_.ok("MQTT(S) client acquired");
  return true;
}

bool ModemMqttTransport::waitResult(String& resp, const String& urc, uint32_t timeoutMs, const String& okLog) {
  const String success = "+" + urc + ": 0,0";
  const String anyResult = "+" + urc + ": 0,";
  const unsigned int alreadyParsed = resp.length();  // earlier bytes were already handed to the parser
  unsigned long start = millis();
  bool ok = false;
  bool done = false;

  while (!done && millis() - start < timeoutMs) {
    modem_.drainInto(resp);

    if (resp.indexOf(success) >= 0) {
      log_.ok(okLog);
      ok = true;
      done = true;
    } else if (resp.indexOf(anyResult) >= 0) {
      log_.err(urc + " returned an error: " + flattenAtResponse(resp));
      done = true;
    } else {
      modem_.idle();
    }
  }
  if (!done) log_.err("Timed out waiting for +" + urc);

  // Receptions that arrived together with the result (e.g. a retained message
  // right after SUBACK) must reach the parser, not be dropped with [resp].
  if (resp.length() > alreadyParsed) feed(resp.substring(alreadyParsed));
  return ok;
}

bool ModemMqttTransport::connectBroker(const String& clientId) {
  log_.step("MQTT(S) CONNECTION ON THE MODEM");

  if (!state_.usingGsm) {
    log_.err("No active 4G for MQTT(S)");
    return false;
  }
  if (!configureTls()) return false;
  if (!startService()) return false;
  if (!acquireClient(clientId)) return false;

  String server = "tcp://" + String(cfg::kMqttServer) + ":" + String(cfg::kMqttPort);
  String prefix = "AT+CMQTTCONNECT=0,\"" + server + "\",60,1,\"" + String(cfg::kMqttUser) + "\",\"";
  String cmd = prefix + String(cfg::kMqttPassword) + "\"";
  String shown = prefix + "********\"";  // the password never reaches the serial log

  String resp;
  if (!modem_.sendOkMasked(cmd, shown, 30000, &resp)) {
    log_.err("Failed to send AT+CMQTTCONNECT");
    return false;
  }
  connected_ = waitResult(resp, "CMQTTCONNECT", 30000, "MQTT(S) connected to HiveMQ Cloud");
  return connected_;
}

bool ModemMqttTransport::publish(const String& topic, const String& payload, int qos, int timeoutSec,
                                 bool retained) {
  if (!connected_) {
    log_.err("GSM MQTT(S) unavailable for publish");
    return false;
  }

  log_.info("Publishing topic: " + topic);
  log_.info("Payload: " + payload);

  if (!modem_.sendPrompt("AT+CMQTTTOPIC=0," + String(topic.length()), 5000)) {
    log_.err("AT+CMQTTTOPIC failed");
    return false;
  }
  if (!modem_.sendRaw(topic, 5000)) {
    log_.err("Failed to send the topic");
    return false;
  }
  if (!modem_.sendPrompt("AT+CMQTTPAYLOAD=0," + String(payload.length()), 5000)) {
    log_.err("AT+CMQTTPAYLOAD failed");
    return false;
  }
  if (!modem_.sendRaw(payload, 5000)) {
    log_.err("Failed to send the payload");
    return false;
  }

  String resp;
  String cmd = "AT+CMQTTPUB=0," + String(qos) + "," + String(timeoutSec) + "," + String(retained ? 1 : 0);
  if (!modem_.sendOk(cmd, 10000, &resp)) {
    log_.err("Publish failed");
    return false;
  }
  return waitResult(resp, "CMQTTPUB", 15000, "Message published to HiveMQ");
}

bool ModemMqttTransport::subscribe(const String& topic, int qos) {
  if (!connected_) {
    log_.err("GSM MQTT(S) unavailable for subscribe");
    return false;
  }

  log_.info("Subscribing to topic: " + topic);

  if (!modem_.sendPrompt("AT+CMQTTSUBTOPIC=0," + String(topic.length()) + "," + String(qos), 5000)) {
    log_.err("AT+CMQTTSUBTOPIC failed");
    return false;
  }
  if (!modem_.sendRaw(topic, 5000)) {
    log_.err("Failed to send the subscribe topic");
    return false;
  }

  String resp;
  if (!modem_.sendOk("AT+CMQTTSUB=0", 10000, &resp)) {
    log_.err("Subscribe failed");
    return false;
  }
  return waitResult(resp, "CMQTTSUB", 15000, "Subscribed");
}

bool ModemMqttTransport::connect() {
  const String clientId = deviceClientId();

  int attempts = 0;
  while (!connected_ && attempts < cfg::kMqttConnectAttempts) {
    attempts++;

    if (priority_.isActive()) {
      log_.warn("GSM MQTT reconnection loop paused by a priority message");
      return false;
    }

    log_.info("GSM MQTT(S) attempt " + String(attempts) + "/" + String(cfg::kMqttConnectAttempts));
    log_.info("ClientID: " + clientId);

    stop();

    if (connectBroker(clientId)) {
      bool helloOk = publish(cfg::kTopicHello, cfg::kHelloMessage, 1, 60, false);
      bool subOk = subscribe(cfg::kTopicCommands, 1);
      subOk = subscribe(cfg::kTopicConfig, 1) && subOk;
      subOk = subscribe(cfg::kTopicSms, 1) && subOk;

      if (helloOk) log_.ok("Hello message published");
      else log_.warn("Failed to publish the hello message");

      if (subOk) log_.ok("Topic subscription done");
      else log_.warn("Failed to subscribe to the topic");
      return true;
    }
    delay(1500);
  }

  log_.err("Could not connect to MQTT(S) over GSM");
  return false;
}

// ---------------------------------------------------------------- reception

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
    log_.info("GSM MQTT reception started. topicLen=" + String(rx_.topicLen) +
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
    log_.ok("GSM MQTT reception done");
    log_.info("GSM RX topic: " + rx_.topic);
    log_.info("GSM RX payload: " + rx_.payload);

    // Queued: delivered from loop(), outside the parser (the handler may send AT commands).
    if (queueCount_ < kQueueSize) {
      int slot = (queueHead_ + queueCount_) % kQueueSize;
      queueTopic_[slot] = rx_.topic;
      queuePayload_[slot] = rx_.payload;
      queueCount_++;
    } else {
      log_.warn("GSM MQTT reception queue full; message dropped: " + rx_.topic);
    }
    rx_ = RxState();
    return;
  }

  if (line.startsWith("+CMQTTDISC:")) {
    log_.warn("Broker closed the GSM MQTT session: " + line);
    connected_ = false;
  }
}

void ModemMqttTransport::feedChar(char c) {
  if (c == '\r') return;
  if (c == '\n') {
    if (lineBuf_.length()) {
      String line = lineBuf_;
      lineBuf_ = "";
      processLine(line);
    }
    return;
  }
  lineBuf_ += c;
  if (lineBuf_.length() > 2048) lineBuf_ = "";
}

void ModemMqttTransport::feed(const String& chunk) {
  for (unsigned int i = 0; i < chunk.length(); i++) feedChar(chunk[i]);
}

void ModemMqttTransport::deliverQueued() {
  if (delivering_) return;  // a handler is running: the outer call keeps delivering
  delivering_ = true;
  while (queueCount_ > 0) {
    String topic = queueTopic_[queueHead_];
    String payload = queuePayload_[queueHead_];
    queueHead_ = (queueHead_ + 1) % kQueueSize;
    queueCount_--;
    if (handler_) handler_(topic, payload);
  }
  delivering_ = false;
}

void ModemMqttTransport::loop() {
  while (modem_.available()) feedChar(modem_.readChar());
  deliverQueued();
}
