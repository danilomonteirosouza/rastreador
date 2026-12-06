import 'package:app/app/core/constants/app_constants.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/geofence.dart';
import 'package:app/app/domain/entities/tracker_event.dart';

/// Geofence rule.
///
/// * The first received position becomes the center (when none is set).
/// * Leaving the radius raises **one** [LeftGeofence]; it re-arms only after
///   the animal returns ([ReturnedToGeofence]).
/// * A radius of zero or less disables the check.
class GeofenceMonitor {
  GeofenceMonitor({this.radiusMeters = AppConstants.defaultRadiusMeters, GeoPoint? center}) : _center = center;

  /// Geofence radius in meters.
  double radiusMeters;

  GeoPoint? _center;
  bool _outside = false;
  GeofenceCheck? _lastCheck;

  GeoPoint? get center => _center;
  bool get isOutside => _outside;
  GeofenceCheck? get lastCheck => _lastCheck;

  Geofence? get geofence =>
      (_center == null || radiusMeters <= 0) ? null : Geofence(center: _center!, radiusMeters: radiusMeters);

  /// Sets a new center and re-arms the alert.
  void recenter(GeoPoint center) {
    _center = center;
    _outside = false;
    _lastCheck = null;
  }

  /// Re-arms the alert keeping the center (e.g. on a new connection).
  void resetAlertState() => _outside = false;

  /// Evaluates [position]; returns the raised event, if any.
  TrackerEvent? onPosition(GeoPoint position, {required String trackerId}) {
    _center ??= position;
    final fence = geofence;
    if (fence == null) return null;

    final check = fence.check(position);
    _lastCheck = check;

    if (!check.inside && !_outside) {
      _outside = true;
      return LeftGeofence(
        trackerId: trackerId,
        position: position,
        center: fence.center,
        distanceMeters: check.distanceMeters,
        radiusMeters: fence.radiusMeters,
      );
    }
    if (check.inside && _outside) {
      _outside = false;
      return ReturnedToGeofence(trackerId: trackerId, position: position);
    }
    return null;
  }
}
