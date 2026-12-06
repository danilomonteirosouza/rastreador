import 'package:app/app/core/constants/app_constants.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/tracker_event.dart';

/// Detects a tracker silent for longer than [threshold].
///
/// Raises **one** [TrackerOffline] per silence period; a new position re-arms
/// it. Only evaluated while connected and after the first position.
class OfflineWatchdog {
  OfflineWatchdog({this.threshold = AppConstants.offlineThreshold});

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

  TrackerOffline? check({required DateTime now, required bool connected, required String trackerId}) {
    final lastSeen = _lastSeenAt;
    if (!connected || lastSeen == null || _alerted) return null;
    final silence = now.difference(lastSeen);
    if (silence < threshold) return null;
    _alerted = true;
    return TrackerOffline(trackerId: trackerId, lastPosition: _lastPosition, silence: silence);
  }
}
