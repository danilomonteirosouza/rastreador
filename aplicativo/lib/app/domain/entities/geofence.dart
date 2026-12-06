import 'package:app/app/core/utils/geo_math.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:equatable/equatable.dart';

/// Result of checking a position against the geofence.
class GeofenceCheck extends Equatable {
  const GeofenceCheck({required this.distanceMeters, required this.inside});

  final double distanceMeters;
  final bool inside;

  @override
  List<Object?> get props => [distanceMeters, inside];
}

/// Circular geofence.
class Geofence extends Equatable {
  const Geofence({required this.center, required this.radiusMeters});

  final GeoPoint center;
  final double radiusMeters;

  /// Distance to the center and whether the position is within the radius (edge included).
  GeofenceCheck check(GeoPoint position) {
    final distance = GeoMath.distanceMeters(center.latitude, center.longitude, position.latitude, position.longitude);
    return GeofenceCheck(distanceMeters: distance, inside: distance <= radiusMeters);
  }

  @override
  List<Object?> get props => [center, radiusMeters];
}
