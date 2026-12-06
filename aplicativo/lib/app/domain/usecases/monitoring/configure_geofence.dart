import 'package:app/app/core/constants/app_constants.dart';
import 'package:app/app/domain/services/geofence_monitor.dart';
import 'package:app/app/domain/services/offline_watchdog.dart';

/// Changes the geofence radius (invalid values fall back to the default).
class SetGeofenceRadius {
  const SetGeofenceRadius(this._geofence);

  final GeofenceMonitor _geofence;

  double call(double radiusMeters) {
    final radius = radiusMeters > 0 ? radiusMeters : AppConstants.defaultRadiusMeters;
    _geofence.radiusMeters = radius;
    return radius;
  }
}

/// Re-arms both alerts (used on every new broker connection).
class ResetMonitoringAlerts {
  const ResetMonitoringAlerts(this._geofence, this._watchdog);

  final GeofenceMonitor _geofence;
  final OfflineWatchdog _watchdog;

  void call() {
    _geofence.resetAlertState();
    _watchdog.resetAlertState();
  }
}
