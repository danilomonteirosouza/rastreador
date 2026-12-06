// Geographic coordinate in decimal degrees.
#pragma once

#include <Arduino.h>

#include "../../core/utils/json_field.h"

struct GeoPosition {
  double latitude = 0.0;
  double longitude = 0.0;

  /// Payload published on rastreador/<id>/pos and parsed by the app.
  String toPayload() const {
    return "{\"lat\":" + String(latitude, 7) + ",\"lng\":" + String(longitude, 7) + "}";
  }

  /// Parses {"lat":..,"lng":..} or the old "latitude: X, longitude: Y" text.
  /// `false` for anything else or out-of-range coordinates.
  static bool parse(const String& payload, GeoPosition& out) {
    double jsonLat, jsonLng;
    if (json::readNumber(payload, "lat", jsonLat) && json::readNumber(payload, "lng", jsonLng)) {
      if (jsonLat < -90 || jsonLat > 90 || jsonLng < -180 || jsonLng > 180 || (jsonLat == 0 && jsonLng == 0)) return false;
      out.latitude = jsonLat;
      out.longitude = jsonLng;
      return true;
    }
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
