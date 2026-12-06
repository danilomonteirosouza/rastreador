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
};
