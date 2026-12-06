// Alert settings sent by the app on rastreador/config (kept only in memory).
#pragma once

#include <Arduino.h>

struct AlertConfig {
  /// SMS recipient in international format (+55...), or empty (no SMS).
  String smsTo;
  /// Geofence; `hasFence` is false until the app defines the center.
  bool hasFence = false;
  double centerLat = 0.0;
  double centerLng = 0.0;
  double radiusMeters = 0.0;

  /// Recipient for logs and ACKs: only the last 4 digits.
  String maskedRecipient() const {
    if (smsTo.length() <= 4) return smsTo.length() ? "***" : "";
    return "***" + smsTo.substring(smsTo.length() - 4);
  }
};
