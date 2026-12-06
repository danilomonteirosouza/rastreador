import 'package:app/app/domain/entities/geo_point.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter/widgets.dart';

/// Geofence to draw on the map.
class MapGeofence extends Equatable {
  const MapGeofence({required this.center, required this.radiusMeters, this.breached = false});

  final GeoPoint center;
  final double radiusMeters;

  /// `true` when the tracker is outside (drawn in alert colors).
  final bool breached;

  @override
  List<Object?> get props => [center, radiusMeters, breached];
}

/// What the map must show, described without any map engine.
class MapScene extends Equatable {
  const MapScene({
    this.trackerPosition,
    this.geofence,
    this.followZoom = 15,
    this.initialCenter = const GeoPoint(-8.05, -35.0),
    this.initialZoom = 7,
    this.recenterRequest = 0,
    this.trackerMarker,
    this.centerMarker,
    this.overlayPadding = EdgeInsets.zero,
  });

  /// Latest tracker position (`null` until the first one arrives).
  final GeoPoint? trackerPosition;

  /// Geofence (`null` while no center is defined).
  final MapGeofence? geofence;

  /// Zoom used when following a new position.
  final double followZoom;

  /// Initial view before the first position (default: Pernambuco).
  final GeoPoint initialCenter;
  final double initialZoom;

  /// Incrementing this number asks the map to re-center on the tracker.
  final int recenterRequest;

  /// Optional custom markers; every provider has a default.
  final WidgetBuilder? trackerMarker;
  final WidgetBuilder? centerMarker;

  /// Area covered by panels over the map (attribution stays out of it).
  final EdgeInsets overlayPadding;

  @override
  List<Object?> get props =>
      [trackerPosition, geofence, followZoom, initialCenter, initialZoom, recenterRequest, overlayPadding];
}
