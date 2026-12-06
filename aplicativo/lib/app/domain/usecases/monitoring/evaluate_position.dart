import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/domain/services/geofence_monitor.dart';
import 'package:app/app/domain/services/offline_watchdog.dart';

/// Applies a new position to the geofence and to the offline watchdog.
class EvaluatePosition {
  const EvaluatePosition(this._geofence, this._watchdog);

  final GeofenceMonitor _geofence;
  final OfflineWatchdog _watchdog;

  /// Returns the raised event (left/returned), if any.
  TrackerEvent? call(GeoPoint position, {required String trackerId, required DateTime at}) {
    _watchdog.onPosition(position, at);
    return _geofence.onPosition(position, trackerId: trackerId);
  }
}
