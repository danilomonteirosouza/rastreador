import 'dart:math' as math;

import 'geo_point.dart';

/// Cálculos geodésicos puros (sem dependência de bibliotecas de mapa).
abstract final class GeoMath {
  /// Raio médio da Terra em metros (o mesmo usado pela `latlong2`).
  static const double earthRadiusMeters = 6371008.8;

  /// Distância em metros entre dois pontos (fórmula de haversine).
  static double distanceMeters(GeoPoint a, GeoPoint b) {
    final lat1 = _rad(a.latitude);
    final lat2 = _rad(b.latitude);
    final dLat = lat2 - lat1;
    final dLng = _rad(b.longitude - a.longitude);
    final h = math.pow(math.sin(dLat / 2), 2) +
        math.cos(lat1) * math.cos(lat2) * math.pow(math.sin(dLng / 2), 2);
    return 2 * earthRadiusMeters * math.asin(math.min(1, math.sqrt(h)));
  }

  static double _rad(double deg) => deg * math.pi / 180.0;
}
