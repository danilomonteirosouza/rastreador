import 'package:bovitrace_core/bovitrace_core.dart';

/// Detecta rastreador sem enviar posições por mais de [threshold].
///
/// Gera **um** [TrackerOffline] por período de silêncio; uma nova posição
/// rearma o alerta. Só avalia enquanto o aplicativo está conectado ao broker
/// e depois da primeira posição recebida.
class OfflineWatchdog {
  OfflineWatchdog({this.threshold = defaultThreshold});

  static const Duration defaultThreshold = Duration(seconds: 60);

  final Duration threshold;
  DateTime? _lastSeenAt;
  GeoPoint? _lastPosition;
  bool _alerted = false;

  void onPosition(GeoPoint position, DateTime at) {
    _lastSeenAt = at;
    _lastPosition = position;
    _alerted = false;
  }

  void resetAlertState() => _alerted = false;

  TrackerOffline? check({
    required DateTime now,
    required bool connected,
    required String trackerId,
  }) {
    final lastSeen = _lastSeenAt;
    if (!connected || lastSeen == null || _alerted) return null;
    final silence = now.difference(lastSeen);
    if (silence < threshold) return null;
    _alerted = true;
    return TrackerOffline(trackerId: trackerId, lastPosition: _lastPosition, silence: silence);
  }
}
