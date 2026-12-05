import 'package:bovitrace_core/bovitrace_core.dart';

import 'geofence.dart';

/// Regra da cerca virtual.
///
/// * A primeira posição recebida define o centro (se ainda não houver).
/// * Ao sair do raio, gera **um** [LeftGeofence]; só volta a alertar depois
///   que o animal retorna ([ReturnedToGeofence]).
/// * Raio menor ou igual a zero desativa a verificação.
class GeofenceMonitor {
  GeofenceMonitor({this.radiusMeters = defaultRadiusMeters, GeoPoint? center}) : _center = center;

  static const double defaultRadiusMeters = 500;

  /// Raio da cerca em metros (zero ou negativo desativa a verificação).
  double radiusMeters;

  GeoPoint? _center;
  bool _outside = false;
  GeofenceCheck? _lastCheck;

  GeoPoint? get center => _center;
  bool get isOutside => _outside;
  GeofenceCheck? get lastCheck => _lastCheck;

  Geofence? get geofence =>
      (_center == null || radiusMeters <= 0) ? null : Geofence(center: _center!, radiusMeters: radiusMeters);

  /// Redefine o centro e rearma o alerta.
  void recenter(GeoPoint center) {
    _center = center;
    _outside = false;
    _lastCheck = null;
  }

  /// Rearma o alerta sem mudar o centro (ex.: nova conexão).
  void resetAlertState() => _outside = false;

  /// Avalia [position] e devolve o evento gerado, se houver.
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
