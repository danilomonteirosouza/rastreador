// Contract: position source (modem GNSS, external GPS module...).
#pragma once

#include "../entities/geo_position.h"

class IPositionProvider {
 public:
  virtual ~IPositionProvider() = default;
  /// Turns the receiver on; `false` if it did not answer.
  virtual bool powerOn() = 0;
  /// Reads the current position; `false` while there is no valid fix.
  virtual bool read(GeoPosition& out) = 0;
};
