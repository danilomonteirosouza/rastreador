import 'package:app/app/domain/entities/geo_point.dart';
import 'package:equatable/equatable.dart';

/// Business events raised by the monitoring rules.
sealed class TrackerEvent extends Equatable {
  const TrackerEvent({required this.trackerId, this.trackerName = '', this.areaName = ''});

  /// Device id of the board.
  final String trackerId;

  /// Animal name given in the app (empty = not named yet).
  final String trackerName;

  /// Area (pasture) name, when the animal has one.
  final String areaName;

  /// "Mimosa", or "rastreador f3c4" while unnamed.
  String get displayName =>
      trackerName.isNotEmpty ? trackerName : 'rastreador ${trackerId.length > 4 ? trackerId.substring(trackerId.length - 4) : trackerId}';
}

/// The animal left the geofence.
final class LeftGeofence extends TrackerEvent {
  const LeftGeofence({
    required super.trackerId,
    super.trackerName,
    super.areaName,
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
  List<Object?> get props => [trackerId, trackerName, areaName, position, center, distanceMeters, radiusMeters];
}

/// The animal came back inside the geofence.
final class ReturnedToGeofence extends TrackerEvent {
  const ReturnedToGeofence({required super.trackerId, super.trackerName, super.areaName, required this.position});

  final GeoPoint position;

  @override
  List<Object?> get props => [trackerId, trackerName, areaName, position];
}

/// The tracker stopped sending positions within the threshold.
final class TrackerOffline extends TrackerEvent {
  const TrackerOffline({
    required super.trackerId,
    super.trackerName,
    super.areaName,
    required this.lastPosition,
    required this.silence,
  });

  final GeoPoint? lastPosition;
  final Duration silence;

  @override
  List<Object?> get props => [trackerId, trackerName, areaName, lastPosition, silence];
}
