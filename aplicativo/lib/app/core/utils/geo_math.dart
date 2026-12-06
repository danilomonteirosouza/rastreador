import 'dart:math' as math;

/// Pure geodesic math on decimal degrees.
abstract final class GeoMath {
  /// Mean Earth radius in meters (same value used by `latlong2`).
  static const double earthRadiusMeters = 6371008.8;

  /// Great-circle distance in meters (haversine formula).
  static double distanceMeters(double lat1, double lng1, double lat2, double lng2) {
    final p1 = _rad(lat1);
    final p2 = _rad(lat2);
    final dLat = p2 - p1;
    final dLng = _rad(lng2 - lng1);
    final h = math.pow(math.sin(dLat / 2), 2) + math.cos(p1) * math.cos(p2) * math.pow(math.sin(dLng / 2), 2);
    return 2 * earthRadiusMeters * math.asin(math.min(1, math.sqrt(h)));
  }

  static double _rad(double deg) => deg * math.pi / 180.0;
}
