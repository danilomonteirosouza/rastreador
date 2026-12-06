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

bool SmsAlerts::handleMessage(const String& topic, const String& payload) {
  if (topic == cfg::kTopicConfig) {
    AlertConfig next;
    String to;
    if (json::readString(payload, "sms_to", to)) next.smsTo = toInternational(to);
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
    config_ = next;
    if (fenceChanged) outside_ = false;  // re-arm with the new area
    log_.ok("Alert config: SMS to " + (config_.smsTo.length() ? config_.maskedRecipient() : String("(none)")) +
            (config_.hasFence ? " | fence " + String(config_.radiusMeters, 0) + " m" : " | no fence yet"));
    return true;
  }

  if (topic == cfg::kTopicSms) {
    String text;
    if (!json::readString(payload, "text", text) || text.length() == 0) text = "BoviTrace: teste de SMS do rastreador.";
    queue(testMessage_, text, "test SMS sent");
    return true;
  }
  return false;
}

void SmsAlerts::onPosition(const GeoPosition& p) {
  if (!config_.hasFence) return;
  double distance = geo::distanceMeters(config_.centerLat, config_.centerLng, p.latitude, p.longitude);
  bool outside = distance > config_.radiusMeters;
  log_.info("Geofence check: " + String(distance, 0) + " m from the center (radius " +
            String(config_.radiusMeters, 0) + " m) -> " + (outside ? "OUTSIDE" : "inside"));

  if (outside && !outside_) {
    String text = "BoviTrace ALERTA: rastreador saiu da area. Dist " + String(distance, 0) + " m (raio " +
                  String(config_.radiusMeters, 0) + " m). Local: https://maps.google.com/?q=" +
                  String(p.latitude, 6) + "," + String(p.longitude, 6);
    queue(fenceAlert_, text, "geofence alert sent");
  }
  outside_ = outside;
}

void SmsAlerts::queue(Pending& slot, const String& text, const String& reason) {
  slot.active = true;
  slot.text = toSmsText(text);
  slot.reason = reason;
  slot.tries = 0;
  slot.nextTryAt = 0;
}

void SmsAlerts::loop() {
  // "Connected over 4G" notice: once per boot, when there is a recipient.
  if (!connectNoticeSent_ && state_.usingGsm && config_.smsTo.length() && !connectNotice_.active) {
    LinkStatus cell = cellular_.status();
    String text = "BoviTrace: rastreador conectado ao 4G " + cell.name;
    if (cell.hasSignal) text += " (sinal " + String(cell.signalDbm) + " dBm)";
    text += ".";
    queue(connectNotice_, text, "4G connection SMS sent");
    connectNoticeSent_ = true;
  }

  trySend(testMessage_);
  trySend(fenceAlert_);
  trySend(connectNotice_);
}

void SmsAlerts::trySend(Pending& slot) {
  if (!slot.active || millis() < slot.nextTryAt) return;

  if (config_.smsTo.length() == 0) {
    log_.warn("SMS not sent: no recipient (set it in the app)");
    ack("failed", "no SMS recipient configured");
    slot.active = false;
    return;
  }

  String error;
  bool ok = sms_.canSend(error) && sms_.send(config_.smsTo, slot.text, error);
  slot.tries++;
  if (ok) {
    log_.ok("SMS sent to " + config_.maskedRecipient() + " (" + slot.reason + ")");
    ack("ok", slot.reason + " to " + config_.maskedRecipient());
    slot.active = false;
    return;
  }

  log_.warn("SMS failed (" + String(slot.tries) + "/" + String(kMaxTries) + "): " + error);
  if (slot.tries >= kMaxTries) {
    ack("failed", "SMS not sent: " + error);
    slot.active = false;
  } else {
    slot.nextTryAt = millis() + kRetryMs;
  }
}

void SmsAlerts::ack(const String& status, const String& rawDetail) {
  String detail = rawDetail;
  detail.replace("\"", "'");
  detail.replace("\\", "/");
  String json = "{\"type\":\"ack\",\"cmd\":\"sms\",\"status\":\"" + status + "\",\"detail\":\"" + detail +
                "\",\"network\":\"" + String(state_.shortName()) + "\",\"millis\":" + String(millis()) + "}";
  log_.info("MQTT ACK: " + json);
  if (publish_) publish_(cfg::kTopicAck, json);
}

String SmsAlerts::statusJson() const {
  String json = "{\"sms_to\":\"" + config_.maskedRecipient() + "\",\"fence\":";
  if (config_.hasFence) {
    json += "{\"lat\":" + String(config_.centerLat, 7) + ",\"lng\":" + String(config_.centerLng, 7) +
            ",\"radius_m\":" + String(config_.radiusMeters, 0) + "}";
  } else {
    json += "null";
  }
  json += ",\"outside\":" + String(outside_ ? "true" : "false") + "}";
  return json;
}
