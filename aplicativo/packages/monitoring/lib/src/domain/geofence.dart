import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:equatable/equatable.dart';

/// Resultado da verificação de uma posição contra a cerca.
class GeofenceCheck extends Equatable {
  const GeofenceCheck({required this.distanceMeters, required this.inside});

  final double distanceMeters;
  final bool inside;

  @override
  List<Object?> get props => [distanceMeters, inside];
}

/// Cerca virtual circular.
class Geofence extends Equatable {
  const Geofence({required this.center, required this.radiusMeters});

  final GeoPoint center;
  final double radiusMeters;

  /// Distância até o centro e se a posição está dentro do raio (borda inclusa).
  GeofenceCheck check(GeoPoint position) {
    final distance = GeoMath.distanceMeters(center, position);
    return GeofenceCheck(distanceMeters: distance, inside: distance <= radiusMeters);
  }

  @override
  List<Object?> get props => [center, radiusMeters];
}
