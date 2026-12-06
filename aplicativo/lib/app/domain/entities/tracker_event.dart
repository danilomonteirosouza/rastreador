import 'package:app/app/domain/entities/geo_point.dart';
import 'package:equatable/equatable.dart';

/// Business events raised by the monitoring rules.
sealed class TrackerEvent extends Equatable {
  const TrackerEvent({required this.trackerId});

  /// Tracker identifier (currently the MQTT topic).
  final String trackerId;
}

/// The animal left the geofence.
final class LeftGeofence extends TrackerEvent {
  const LeftGeofence({
    required super.trackerId,
    required this.position,
    required this.center,
    required this.distanceMeters,
    required this.radiusMeters,
  });

  final GeoPoint position;
  final GeoPoint center;
  final double distanceMeters;
  final double radiusMeters;

  @override
  List<Object?> get props => [trackerId, position, center, distanceMeters, radiusMeters];
}

/// The animal came back inside the geofence.
final class ReturnedToGeofence extends TrackerEvent {
  const ReturnedToGeofence({required super.trackerId, required this.position});

  final GeoPoint position;

  @override
  List<Object?> get props => [trackerId, position];
}

/// The tracker stopped sending positions within the threshold.
final class TrackerOffline extends TrackerEvent {
  const TrackerOffline({required super.trackerId, required this.lastPosition, required this.silence});

  final GeoPoint? lastPosition;
  final Duration silence;

  @override
  List<Object?> get props => [trackerId, lastPosition, silence];
}
