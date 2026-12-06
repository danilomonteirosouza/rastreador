// Geographic coordinate in decimal degrees.
#pragma once

#include <Arduino.h>

struct GeoPosition {
  double latitude = 0.0;
  double longitude = 0.0;

  /// Payload format published to the broker and parsed by the app.
  String toPayload() const {
    return "latitude: " + String(latitude, 7) + ", longitude: " + String(longitude, 7);
  }

  /// Parses the payload format ("latitude: X, longitude: Y", case-insensitive).
  /// `false` for anything else (e.g. commands) or out-of-range coordinates.
  static bool parse(const String& payload, GeoPosition& out) {
    String text = payload;
    text.toLowerCase();
    int lat = text.indexOf("latitude:");
    int lng = text.indexOf("longitude:");
    if (lat < 0 || lng < 0) return false;
    int comma = text.indexOf(',', lat);
    String latText = text.substring(lat + 9, comma > lat ? comma : text.length());
    String lngText = text.substring(lng + 10);
    latText.trim();
    lngText.trim();
    if (latText.length() == 0 || lngText.length() == 0) return false;
    double la = latText.toDouble();
    double lo = lngText.toDouble();
    if (la < -90 || la > 90 || lo < -180 || lo > 180 || (la == 0 && lo == 0)) return false;
    out.latitude = la;
    out.longitude = lo;
    return true;
  }
};
