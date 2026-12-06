import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/services/geofence_monitor.dart';

/// Moves the geofence center to [position].
class RecenterGeofence {
  const RecenterGeofence(this._geofence);

  final GeofenceMonitor _geofence;

  void call(GeoPoint position) => _geofence.recenter(position);
}
