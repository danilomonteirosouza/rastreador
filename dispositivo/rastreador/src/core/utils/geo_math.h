// Distance between coordinates (haversine), shared by the rules that need it.
#pragma once

#include <math.h>

namespace geo {

inline double distanceMeters(double lat1, double lng1, double lat2, double lng2) {
  constexpr double kEarthRadius = 6371000.0;
  constexpr double kDeg = M_PI / 180.0;
  double dLat = (lat2 - lat1) * kDeg;
  double dLng = (lng2 - lng1) * kDeg;
  double a = sin(dLat / 2) * sin(dLat / 2) + cos(lat1 * kDeg) * cos(lat2 * kDeg) * sin(dLng / 2) * sin(dLng / 2);
  return kEarthRadius * 2 * atan2(sqrt(a), sqrt(1 - a));
}

}  // namespace geo
