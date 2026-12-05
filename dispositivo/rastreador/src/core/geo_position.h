// Coordenada geográfica em graus decimais.
#pragma once

#include <Arduino.h>

struct GeoPosition {
  double latitude = 0.0;
  double longitude = 0.0;

  /// Formato publicado e interpretado pelo aplicativo.
  String toPayload() const {
    return "latitude: " + String(latitude, 7) + ", longitude: " + String(longitude, 7);
  }
};
