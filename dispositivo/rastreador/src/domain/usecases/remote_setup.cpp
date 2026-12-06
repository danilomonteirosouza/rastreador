#include "remote_setup.h"

#include "../../core/utils/json_field.h"

namespace {

constexpr unsigned long kRollbackAfterMs = 120000UL;

/// Value of "key" inside the object "block" (flat search after the block name).
bool readIn(const String& json, const String& block, const String& key, String& out, bool keepNewlines = false) {
  int b = json.indexOf("\"" + block + "\"");
  if (b < 0) return false;
  int end = json.indexOf('}', b);
  if (end < 0) return false;
  return json::readString(json.substring(b, end + 1), key, out, keepNewlines);
}

/// Largest certificate kept in flash (NVS strings hold up to ~4000 bytes).
constexpr unsigned int kMaxCaLength = 3900;

String mask(const String& secret) { return secret.length() ? String("***") : String("(empty)"); }

}  // namespace

void RemoteSetup::handle(const String& payload) {
  if (payload.length() == 0) return;  // retained message cleared by the app
  request_ = payload;
  hasRequest_ = true;
}

void RemoteSetup::loop() {
  if (hasRequest_ && !pending_) {
    hasRequest_ = false;
    apply();
  }

  if (pending_) {
    bool connected = mqttConnected_ && mqttConnected_();
    if (!connected) sawDrop_ = true;
    if (connected && sawDrop_) {
      settings_.version = pendingVersion_;
      store_.save(settings_);
      pending_ = false;
      log_.ok("Remote setup v" + String(pendingVersion_) + " active and saved");
      ack("ok", "new settings active", pendingVersion_);
      if (notify_) notify_("config v" + String(pendingVersion_) + " ativa. " + summary());
    } else if (millis() - pendingSince_ > kRollbackAfterMs) {
      log_.err("Remote setup v" + String(pendingVersion_) + " could not connect. Restoring the previous settings.");
      bool wifiChanged = !settings_.sameWifi(previous_);
      settings_ = previous_;
      settings_.failedVersion = pendingVersion_;  // the retained copy will not be retried
      store_.save(settings_);
      pending_ = false;
      lateAck_ = "rolled_back";
      lateAckVersion_ = pendingVersion_;
      lateAckDetail_ = "could not connect with the new settings; previous settings restored";
      if (notify_) {
        notify_("config v" + String(pendingVersion_) + " falhou; voltou para v" + String(settings_.version) + ". " +
                summary());
      }
      if (wifiChanged && wifiRestarted_ && restartWifi_) restartWifi_();
      if (restartMqtt_) restartMqtt_();
    }
  }

  if (lateAck_.length() && mqttConnected_ && mqttConnected_()) {
    ack(lateAck_, lateAckDetail_, lateAckVersion_);
    lateAck_ = "";
  }
}

void RemoteSetup::apply() {
  double v = 0;
  if (!json::readNumber(request_, "v", v)) {
    ack("failed", "missing version (v)", 0);
    return;
  }
  uint32_t version = static_cast<uint32_t>(v);
  if (version <= settings_.version) {
    ack("ok", "already applied", version);
    return;
  }
  if (version == settings_.failedVersion) {
    ack("rolled_back", "this version already failed to connect; send a new one", version);
    return;
  }

  DeviceSettings next = settings_;
  String text;
  double number;
  if (readIn(request_, "mqtt", "host", text)) next.mqttHost = text;
  if (readIn(request_, "mqtt", "user", text)) next.mqttUser = text;
  if (readIn(request_, "mqtt", "pass", text)) next.mqttPass = text;
  {
    int b = request_.indexOf("\"mqtt\"");
    int end = b < 0 ? -1 : request_.indexOf('}', b);
    if (end > b) {
      String block = request_.substring(b, end + 1);
      if (json::readNumber(block, "port", number) && number > 0 && number < 65536) next.mqttPort = static_cast<uint16_t>(number);
      bool tls;
      if (json::readBool(block, "tls", tls)) next.mqttTls = tls;
    }
  }
  if (readIn(request_, "mqtt", "ca", text, true)) {
    text.trim();
    if (text.length() > kMaxCaLength || (text.length() && text.indexOf("-----BEGIN CERTIFICATE-----") < 0)) {
      ack("failed", "invalid certificate (PEM up to 3900 bytes)", version);
      return;
    }
    next.mqttCa = text;
  }
  if (readIn(request_, "wifi", "ssid", text)) next.wifiSsid = text;
  if (readIn(request_, "wifi", "pass", text)) next.wifiPass = text;
  if (readIn(request_, "apn", "name", text)) next.apn = text;
  if (readIn(request_, "apn", "user", text)) next.apnUser = text;
  if (readIn(request_, "apn", "pass", text)) next.apnPass = text;

  log_.step("REMOTE SETUP v" + String(version));
  log_.info("Broker: " + next.mqttHost + ":" + String(next.mqttPort) + (next.mqttTls ? " TLS" : " no TLS") + " user " +
            next.mqttUser + " pass " + mask(next.mqttPass) + " | CA " +
            (next.mqttCa.length() ? "from the app (" + String(next.mqttCa.length()) + " bytes)" : String("built-in bundle")));
  log_.info("Wi-Fi: " + next.wifiSsid + " pass " + mask(next.wifiPass) + " | APN: " +
            (next.apn.length() ? next.apn : String("automatic")));

  bool brokerChanged = !next.sameBroker(settings_);
  bool wifiInUseChanged = !next.sameWifi(settings_) && state_.usingWifi;

  if (!brokerChanged && !wifiInUseChanged) {
    next.version = version;
    settings_ = next;
    store_.save(settings_);
    ack("ok", "saved (used on the next Wi-Fi/4G connection)", version);
    if (notify_) notify_("config v" + String(version) + " salva. " + summary());
    return;
  }

  // Applied with a safety net (see the header).
  ack("applying", "reconnecting with the new settings", version);
  previous_ = settings_;
  settings_ = next;
  pending_ = true;
  sawDrop_ = false;
  pendingSince_ = millis();
  pendingVersion_ = version;
  wifiRestarted_ = wifiInUseChanged;
  if (wifiInUseChanged && restartWifi_) restartWifi_();
  if (restartMqtt_) restartMqtt_();
}

void RemoteSetup::ack(const String& status, const String& detail, uint32_t version) {
  String json = "{\"type\":\"ack\",\"id\":\"" + topics_.id + "\",\"cmd\":\"setup\",\"v\":" +
                String(version) + ",\"status\":\"" + status +
                "\",\"detail\":\"" + detail + "\",\"network\":\"" + String(state_.shortName()) +
                "\",\"millis\":" + String(millis()) + "}";
  log_.info("MQTT ACK: " + json);
  if (publish_) publish_(topics_.ack, json);
}

String RemoteSetup::summary() const {
  String host = settings_.mqttHost;
  if (host.length() > 24) host = host.substring(0, 8) + "..." + host.substring(host.length() - 12);
  return "Broker " + host + ":" + String(settings_.mqttPort) + ", Wi-Fi " +
         (settings_.wifiSsid.length() ? settings_.wifiSsid : String("-")) + ", APN " +
         (settings_.apn.length() ? settings_.apn : String("auto")) + ".";
}

String RemoteSetup::statusJson() const {
  return "{\"v\":" + String(settings_.version) + ",\"broker\":\"" + settings_.mqttHost + "\",\"wifi\":\"" +
         settings_.wifiSsid + "\",\"apn\":\"" + (settings_.apn.length() ? settings_.apn : String("auto")) + "\"}";
}
