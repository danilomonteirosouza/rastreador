import 'package:app/app/core/constants/app_constants.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/geofence.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/domain/entities/tracker_event.dart';

/// Monitoring rules for every animal of the herd.
///
/// * Area: leaving the animal's area raises **one** [LeftGeofence]; it re-arms
///   when the animal returns ([ReturnedToGeofence]) or the area changes.
///   Animals without an area are not checked.
/// * Silence: no position for [offlineThreshold] – or the broker reporting the
///   board offline (last will) – raises **one** [TrackerOffline]; a new
///   position re-arms it.
class HerdMonitor {
  HerdMonitor({this.offlineThreshold = AppConstants.offlineThreshold});

  final Duration offlineThreshold;

  final Map<String, bool> _outside = {};
  final Map<String, String?> _areaOf = {};
  final Map<String, GeofenceCheck> _checks = {};
  final Map<String, DateTime> _lastSeen = {};
  final Map<String, GeoPoint> _lastPosition = {};
  final Set<String> _offlineAlerted = {};

  GeofenceCheck? lastCheck(String trackerId) => _checks[trackerId];
  bool isOutside(String trackerId) => _outside[trackerId] ?? false;
  DateTime? lastSeen(String trackerId) => _lastSeen[trackerId];

  /// Evaluates a position of [tracker] (in [area], when it has one).
  TrackerEvent? onPosition({required Tracker tracker, Area? area, required GeoPoint position, required DateTime at}) {
    final id = tracker.id;
    _lastSeen[id] = at;
    _lastPosition[id] = position;
    _offlineAlerted.remove(id);

    if (_areaOf[id] != area?.id) {
      // New or changed area: re-arm.
      _areaOf[id] = area?.id;
      _outside[id] = false;
      _checks.remove(id);
    }
    if (area == null || area.radiusMeters <= 0) return null;

    final check = area.geofence.check(position);
    _checks[id] = check;
    final wasOutside = _outside[id] ?? false;
    if (!check.inside && !wasOutside) {
      _outside[id] = true;
      return LeftGeofence(
        trackerId: id,
        trackerName: tracker.name,
        areaName: area.name,
        position: position,
        center: area.center,
        distanceMeters: check.distanceMeters,
        radiusMeters: area.radiusMeters,
      );
    }
    if (check.inside && wasOutside) {
      _outside[id] = false;
      return ReturnedToGeofence(trackerId: id, trackerName: tracker.name, areaName: area.name, position: position);
    }
    return null;
  }

  /// Animals silent for longer than [offlineThreshold] (only while connected).
  List<TrackerOffline> checkSilence({required Iterable<Tracker> trackers, required DateTime now, required bool connected}) {
    if (!connected) return const [];
    final events = <TrackerOffline>[];
    for (final t in trackers) {
      final seen = _lastSeen[t.id];
      if (seen == null || _offlineAlerted.contains(t.id)) continue;
      final silence = now.difference(seen);
      if (silence < offlineThreshold) continue;
      _offlineAlerted.add(t.id);
      events.add(TrackerOffline(trackerId: t.id, trackerName: t.name, lastPosition: _lastPosition[t.id], silence: silence));
    }
    return events;
  }

  /// The broker reported the board offline (last will).
  TrackerOffline? onOffline({required Tracker tracker, required DateTime now}) {
    if (_offlineAlerted.contains(tracker.id)) return null;
    _offlineAlerted.add(tracker.id);
    final seen = _lastSeen[tracker.id];
    return TrackerOffline(
      trackerId: tracker.id,
      trackerName: tracker.name,
      lastPosition: _lastPosition[tracker.id],
      silence: seen == null ? Duration.zero : now.difference(seen),
    );
  }

  /// Re-checks [tracker] after its area changed (keeps the last position).
  TrackerEvent? onAreaChanged({required Tracker tracker, Area? area}) {
    final position = _lastPosition[tracker.id];
    final at = _lastSeen[tracker.id];
    _areaOf.remove(tracker.id);
    if (position == null || at == null) return null;
    return onPosition(tracker: tracker, area: area, position: position, at: at);
  }

  void forget(String trackerId) {
    for (final m in [_outside, _areaOf, _checks, _lastSeen, _lastPosition]) {
      m.remove(trackerId);
    }
    _offlineAlerted.remove(trackerId);
  }
}
