// Alert settings sent by the app on rastreador/<id>/config (kept only in memory).
#pragma once

#include <Arduino.h>

#include <vector>

struct AlertConfig {
  /// At most this many SMS recipients per board (each one costs an SMS).
  static constexpr size_t kMaxRecipients = 4;

  /// Animal name and area name given in the app (used in the SMS texts).
  String name;
  String area;
  /// SMS recipients in international format (+55...): the team's (or the
  /// general) phone plus the supervision phones. Empty = no SMS.
  std::vector<String> smsTo;
  /// Geofence; `hasFence` is false until the app defines the center.
  bool hasFence = false;
  double centerLat = 0.0;
  double centerLng = 0.0;
  double radiusMeters = 0.0;

  bool hasRecipients() const { return !smsTo.empty(); }

  /// One recipient for logs and ACKs: only the last 4 digits.
  static String mask(const String& phone) {
    if (phone.length() <= 4) return phone.length() ? "***" : "";
    return "***" + phone.substring(phone.length() - 4);
  }

  /// "***3033, ***4051" (empty when there is none).
  String maskedRecipients() const {
    String out;
    for (const String& p : smsTo) out += (out.length() ? ", " : "") + mask(p);
    return out;
  }
};
