#include "sms_alerts.h"

#include "../../core/config/app_config.h"
#include "../../core/utils/geo_math.h"
#include "../../core/utils/json_field.h"

namespace {

constexpr int kMaxTries = 5;
constexpr unsigned long kRetryMs = 60000UL;

/// Digits only; 10 to 15 digits become "+<digits>", anything else "".
String toInternational(const String& phone) {
  String digits;
  for (unsigned int i = 0; i < phone.length(); i++) {
    if (isdigit(phone[i])) digits += phone[i];
  }
  return (digits.length() >= 10 && digits.length() <= 15) ? "+" + digits : "";
}

}  // namespace

String SmsAlerts::toSmsText(const String& text) {
  String out;
  for (unsigned int i = 0; i < text.length() && out.length() < 160; i++) {
    char c = text[i];
    if (c == '\n' || c == '\r' || c == '\t') c = ' ';
    if (c >= 0x20 && c <= 0x7E) out += c;  // non-ASCII bytes (accents) are dropped
  }
  return out;
}

String SmsAlerts::animal() const {
  return config_.name.length() ? config_.name : "rastreador " + topics_.shortId();
}

void SmsAlerts::handleConfig(const String& payload) {
  AlertConfig next;
  String text;
  if (json::readString(payload, "name", text)) next.name = toSmsText(text);
  if (json::readString(payload, "area", text)) next.area = toSmsText(text);
  std::vector<String> phones;
  if (json::readStringList(payload, "sms_to", phones)) {
    for (const String& raw : phones) {
      String phone = toInternational(raw);
      bool repeated = false;
      for (const String& p : next.smsTo) repeated = repeated || p == phone;
      if (phone.length() && !repeated && next.smsTo.size() < AlertConfig::kMaxRecipients) next.smsTo.push_back(phone);
    }
  }
  double lat, lng, radius;
  if (json::readNumber(payload, "lat", lat) && json::readNumber(payload, "lng", lng) &&
      json::readNumber(payload, "radius_m", radius) && radius > 0) {
    next.hasFence = true;
    next.centerLat = lat;
    next.centerLng = lng;
    next.radiusMeters = radius;
  }
  bool fenceChanged = next.hasFence != config_.hasFence || next.centerLat != config_.centerLat ||
                      next.centerLng != config_.centerLng || next.radiusMeters != config_.radiusMeters;
  bool changed = fenceChanged || next.name != config_.name || next.area != config_.area || next.smsTo != config_.smsTo;
  bool firstAfterBoot = !configured_;
  configured_ = true;
  config_ = next;
  if (fenceChanged) outside_ = false;  // re-arm with the new area

  // Changed while running (not the retained copy delivered at every boot): confirm by SMS,
  // to the new recipient when the number changed.
  if (changed && !firstAfterBoot && config_.hasRecipients()) {
    String text = "BoviTrace: config de " + animal() + " atualizada. Alertas para " + String(config_.smsTo.size()) +
                  (config_.smsTo.size() == 1 ? " numero" : " numeros");
    if (config_.hasFence) {
      text += "; area " + (config_.area.length() ? config_.area + " " : String("")) + "(raio " +
              String(config_.radiusMeters, 0) + " m)";
    }
    queue(settingsNotice_, text + ".", "settings SMS sent");
  }
  log_.ok("Alert config: " + animal() + " | SMS to " +
          (config_.hasRecipients() ? config_.maskedRecipients() : String("(none)")) +
          (config_.hasFence ? " | area " + (config_.area.length() ? config_.area + " " : String("")) +
                                  String(config_.radiusMeters, 0) + " m"
                            : " | no area yet"));
}

void SmsAlerts::notifySettings(const String& text) {
  queue(settingsNotice_, "BoviTrace: " + animal() + " " + text, "settings SMS sent");
}

void SmsAlerts::requestTest() {
  queue(testMessage_, "BoviTrace: teste de SMS de " + animal() + ".", "test SMS sent");
}

void SmsAlerts::onPosition(const GeoPosition& p) {
  if (!config_.hasFence) return;
  double distance = geo::distanceMeters(config_.centerLat, config_.centerLng, p.latitude, p.longitude);
  bool outside = distance > config_.radiusMeters;
  log_.info("Geofence check: " + String(distance, 0) + " m from the center (radius " +
            String(config_.radiusMeters, 0) + " m) -> " + (outside ? "OUTSIDE" : "inside"));

  if (outside && !outside_) {
    String where = config_.area.length() ? "saiu de " + config_.area : String("saiu da area");
    String text = "BoviTrace ALERTA: " + animal() + " " + where + ". Dist " + String(distance, 0) + " m (raio " +
                  String(config_.radiusMeters, 0) + " m). https://maps.google.com/?q=" + String(p.latitude, 6) +
                  "," + String(p.longitude, 6);
    queue(fenceAlert_, text, "geofence alert sent");
  }
  outside_ = outside;
}

void SmsAlerts::queue(Pending& slot, const String& text, const String& reason) {
  slot.active = true;
  slot.text = toSmsText(text);
  slot.reason = reason;
  slot.sentMask = 0;
  slot.tries = 0;
  slot.nextTryAt = 0;
}

void SmsAlerts::loop() {
  // "Connected over 4G" notice: once per boot, when there is a recipient.
  if (!connectNoticeSent_ && state_.usingGsm && config_.hasRecipients() && !connectNotice_.active) {
    LinkStatus cell = cellular_.status();
    String text = "BoviTrace: " + animal() + " conectado ao 4G " + cell.name;
    if (cell.hasSignal) text += " (sinal " + String(cell.signalDbm) + " dBm)";
    text += ".";
    queue(connectNotice_, text, "4G connection SMS sent");
    connectNoticeSent_ = true;
  }

  trySend(testMessage_);
  trySend(fenceAlert_);
  trySend(connectNotice_);
  trySend(settingsNotice_);
}

void SmsAlerts::trySend(Pending& slot) {
  if (!slot.active || millis() < slot.nextTryAt) return;

  if (!config_.hasRecipients()) {
    log_.warn("SMS not sent: no recipient (set it in the app)");
    ack("failed", "no SMS recipient configured");
    slot.active = false;
    return;
  }

  // Each recipient once: a retry only goes to those that have not received it yet.
  String error;
  String sentNow;
  size_t pending = 0;
  for (size_t i = 0; i < config_.smsTo.size(); i++) {
    if (slot.sentMask & (1UL << i)) continue;
    String why;
    if (sms_.canSend(why) && sms_.send(config_.smsTo[i], slot.text, why)) {
      slot.sentMask |= (1UL << i);
      sentNow += (sentNow.length() ? ", " : "") + AlertConfig::mask(config_.smsTo[i]);
    } else {
      pending++;
      error = why;
    }
  }
  slot.tries++;
  String sentAll;
  for (size_t i = 0; i < config_.smsTo.size(); i++) {
    if (slot.sentMask & (1UL << i)) sentAll += (sentAll.length() ? ", " : "") + AlertConfig::mask(config_.smsTo[i]);
  }
  if (sentNow.length()) log_.ok("SMS sent to " + sentNow + " (" + slot.reason + ")");
  if (pending == 0) {
    ack("ok", slot.reason + " to " + sentAll);
    slot.active = false;
    return;
  }

  log_.warn("SMS failed for " + String(pending) + " recipient(s) (" + String(slot.tries) + "/" + String(kMaxTries) + "): " + error);
  if (slot.tries >= kMaxTries) {
    if (sentAll.length()) {
      ack("partial", slot.reason + " to " + sentAll + "; " + String(pending) + " not sent: " + error);
    } else {
      ack("failed", "SMS not sent: " + error);
    }
    slot.active = false;
  } else {
    slot.nextTryAt = millis() + kRetryMs;
  }
}

void SmsAlerts::ack(const String& status, const String& rawDetail) {
  String detail = rawDetail;
  detail.replace("\"", "'");
  detail.replace("\\", "/");
  String json = "{\"type\":\"ack\",\"id\":\"" + topics_.id + "\",\"cmd\":\"sms\",\"status\":\"" + status + "\",\"detail\":\"" + detail +
                "\",\"network\":\"" + String(state_.shortName()) + "\",\"millis\":" + String(millis()) + "}";
  log_.info("MQTT ACK: " + json);
  if (publish_) publish_(topics_.ack, json);
}

String SmsAlerts::statusJson() const {
  String json = "{\"sms_to\":\"" + config_.maskedRecipients() + "\",\"fence\":";
  if (config_.hasFence) {
    json += "{\"lat\":" + String(config_.centerLat, 7) + ",\"lng\":" + String(config_.centerLng, 7) +
            ",\"radius_m\":" + String(config_.radiusMeters, 0) + "}";
  } else {
    json += "null";
  }
  json += ",\"outside\":" + String(outside_ ? "true" : "false") + "}";
  return json;
}
