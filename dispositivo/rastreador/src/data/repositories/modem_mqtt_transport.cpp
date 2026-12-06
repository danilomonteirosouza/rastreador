#include "modem_mqtt_transport.h"

#include "../../core/config/app_config.h"
#include "../../core/config/root_ca.h"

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

namespace {

/// The [index]-th certificate (PEM) of the built-in bundle, or "" past the end.
String bundleCertificate(int index) {
  const String all(kRootCa);
  const String endMark = "-----END CERTIFICATE-----";
  int from = 0;
  for (int i = 0;; i++) {
    int begin = all.indexOf("-----BEGIN CERTIFICATE-----", from);
    if (begin < 0) return "";
    int end = all.indexOf(endMark, begin);
    if (end < 0) return "";
    end += endMark.length();
    if (i == index) return all.substring(begin, end) + '\n';
    from = end;
  }
}

int bundleSize() {
  int n = 0;
  while (bundleCertificate(n).length()) n++;
  return n;
}

}  // namespace

String ModemMqttTransport::caFile() const {
  if (settings_.mqttCa.length()) return cfg::kModemCustomCaFilename;
  return String(cfg::kModemCaPrefix) + String(caIndex_) + ".pem";
}

void ModemMqttTransport::tryNextRootCertificate() {
  if (settings_.mqttCa.length() || !settings_.mqttTls) return;
  if (bundleCount_ == 0) bundleCount_ = bundleSize();
  if (bundleCount_ <= 1) return;
  caIndex_ = (caIndex_ + 1) % bundleCount_;
  log_.info("Next attempt with root certificate " + String(caIndex_ + 1) + "/" + String(bundleCount_));
}

int ModemMqttTransport::connectAttempts() {
  if (settings_.mqttCa.length() || !settings_.mqttTls) return cfg::kMqttConnectAttempts;
  if (bundleCount_ == 0) bundleCount_ = bundleSize();
  return max(cfg::kMqttConnectAttempts, bundleCount_ + 1);  // every root at least once
}

bool ModemMqttTransport::ensureRootCertificate() {
  const bool custom = settings_.mqttCa.length() > 0;
  if (!custom) {
    // Built-in bundle, one file per root (uploaded once; they only change with a new firmware).
    if (bundleReady_) return true;
    if (bundleCount_ == 0) bundleCount_ = bundleSize();
    String list;
    if (!modem_.sendOk("AT+CCERTLIST", 10000, &list)) log_.warn("AT+CCERTLIST failed");
    for (int i = 0; i < bundleCount_; i++) {
      String file = String(cfg::kModemCaPrefix) + String(i) + ".pem";
      if (list.indexOf(file) >= 0) continue;
      if (!uploadCertificate(file, bundleCertificate(i).c_str())) return false;
    }
    bundleReady_ = true;
    log_.ok("Root certificates ready in the modem (" + String(bundleCount_) + ")");
    return true;
  }
  // Certificate from the app: uploaded again whenever it changes.
  if (uploadedCustomCa_ == settings_.mqttCa) return true;
  if (!uploadCertificate(cfg::kModemCustomCaFilename, settings_.mqttCa.c_str())) return false;
  uploadedCustomCa_ = settings_.mqttCa;
  log_.ok("Certificate from the app ready in the modem");
  return true;
}

// ---------------------------------------------------------------- session

void ModemMqttTransport::prepare() {
  log_.step("GSM MQTT CLIENT SETUP");
  log_.info("GSM broker: " + settings_.mqttHost + ":" + String(settings_.mqttPort));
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
  if (!modem_.sendOk("AT+CSSLCFG=\"cacert\",0,\"" + caFile() + "\"", 5000)) return false;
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

  // Last parameter: 1 = MQTT over TLS, 0 = plain TCP (private network only).
  if (!modem_.sendOk("AT+CMQTTACCQ=0,\"" + clientId + "\"," + String(settings_.mqttTls ? 1 : 0), 8000)) {
    log_.err("AT+CMQTTACCQ failed");
    return false;
  }
  if (settings_.mqttTls && !modem_.sendOk("AT+CMQTTSSLCFG=0,0", 5000)) {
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

bool ModemMqttTransport::setLastWill(const MqttSession& session) {
  if (session.willTopic.length() == 0) return true;
  // The broker publishes this when the connection drops (A7670: no retain flag for the will).
  if (!modem_.sendPrompt("AT+CMQTTWILLTOPIC=0," + String(session.willTopic.length()), 5000) ||
      !modem_.sendRaw(session.willTopic, 5000) ||
      !modem_.sendPrompt("AT+CMQTTWILLMSG=0," + String(session.willPayload.length()) + ",1", 5000) ||
      !modem_.sendRaw(session.willPayload, 5000)) {
    log_.warn("Last will not configured (offline status will rely on the app timeout)");
    return false;
  }
  log_.ok("Last will configured");
  return true;
}

bool ModemMqttTransport::connectBroker(const MqttSession& session) {
  const String& clientId = session.clientId;
  log_.step("MQTT(S) CONNECTION ON THE MODEM");

  if (!state_.usingGsm) {
    log_.err("No active 4G for MQTT(S)");
    return false;
  }
  if (settings_.mqttTls && !configureTls()) return false;
  if (!startService()) return false;
  if (!acquireClient(clientId)) return false;
  setLastWill(session);

  String server = "tcp://" + settings_.mqttHost + ":" + String(settings_.mqttPort);
  String prefix = "AT+CMQTTCONNECT=0,\"" + server + "\",60,1,\"" + settings_.mqttUser + "\",\"";
  String cmd = prefix + settings_.mqttPass + "\"";
  String shown = prefix + "********\"";  // the password never reaches the serial log

  String resp;
  if (!modem_.sendOkMasked(cmd, shown, 30000, &resp)) {
    log_.err("Failed to send AT+CMQTTCONNECT");
    return false;
  }
  connected_ = waitResult(resp, "CMQTTCONNECT", 30000, "MQTT(S) connected to " + settings_.mqttHost);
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
  const MqttSession session = session_ ? session_() : MqttSession();
  const String& clientId = session.clientId;

  int attempts = 0;
  const int maxAttempts = connectAttempts();
  while (!connected_ && attempts < maxAttempts) {
    attempts++;

    if (priority_.isActive()) {
      log_.warn("GSM MQTT reconnection loop paused by a priority message");
      return false;
    }

    log_.info("GSM MQTT(S) attempt " + String(attempts) + "/" + String(maxAttempts));
    log_.info("ClientID: " + clientId);

    stop();

    if (connectBroker(session)) {
      bool pubOk = true;
      for (const auto& p : session.onConnect) pubOk = publish(p.topic, p.payload, 1, 60, p.retained) && pubOk;
      bool subOk = true;
      for (const auto& t : session.subscriptions) subOk = subscribe(t, 1) && subOk;

      if (pubOk) log_.ok("Presence published (info + online)");
      else log_.warn("Failed to publish the presence messages");
      if (subOk) log_.ok("Topic subscription done");
      else log_.warn("Failed to subscribe to a topic");
      return true;
    }
    // The broker's authority may be another root of the bundle: the next attempt tries it.
    tryNextRootCertificate();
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
  if (lineBuf_.length() > cfg::kMaxMqttMessageBytes) lineBuf_ = "";  // garbage without line ends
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
