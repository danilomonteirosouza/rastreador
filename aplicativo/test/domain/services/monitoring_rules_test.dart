import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/domain/services/geofence_monitor.dart';
import 'package:app/app/domain/services/offline_watchdog.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  const center = GeoPoint(-7.5609, -35.0020);
  const inside = GeoPoint(-7.5620, -35.0020); // ~120 m
  const outside = GeoPoint(-7.5700, -35.0020); // ~1 km

  group('GeoPoint', () {
    test('tryCreate rejects out-of-range coordinates', () {
      expect(GeoPoint.tryCreate(91, 0), isNull);
      expect(GeoPoint.tryCreate(0, -181), isNull);
      expect(GeoPoint.tryCreate(double.nan, 0), isNull);
    });
    test('format uses 7 decimals', () {
      expect(const GeoPoint(-7.5609, -35.002).format(), 'latitude: -7.5609000, longitude: -35.0020000');
    });
  });

  group('GeofenceMonitor', () {
    test('first position becomes the center without an alert', () {
      final m = GeofenceMonitor();
      expect(m.onPosition(center, trackerId: 't'), isNull);
      expect(m.center, center);
    });

    test('leaving raises a single LeftGeofence; returning raises ReturnedToGeofence', () {
      final m = GeofenceMonitor(center: center);
      expect(m.onPosition(inside, trackerId: 't'), isNull);
      final left = m.onPosition(outside, trackerId: 't');
      expect(left, isA<LeftGeofence>());
      expect((left! as LeftGeofence).distanceMeters, closeTo(1000, 20));
      expect(m.onPosition(outside, trackerId: 't'), isNull, reason: 'no repeated alert');
      expect(m.onPosition(inside, trackerId: 't'), isA<ReturnedToGeofence>());
      expect(m.onPosition(outside, trackerId: 't'), isA<LeftGeofence>(), reason: 're-armed after returning');
    });

    test('zero radius disables the check', () {
      final m = GeofenceMonitor(center: center, radiusMeters: 0);
      expect(m.onPosition(outside, trackerId: 't'), isNull);
      expect(m.geofence, isNull);
    });

    test('recentering re-arms the alert', () {
      final m = GeofenceMonitor(center: center);
      expect(m.onPosition(outside, trackerId: 't'), isA<LeftGeofence>());
      m.recenter(outside);
      expect(m.onPosition(outside, trackerId: 't'), isNull);
    });
  });

  group('OfflineWatchdog', () {
    final t0 = DateTime(2026, 12, 5, 19);

    test('alerts once after 60 s without a position, only while connected', () {
      final w = OfflineWatchdog()..onPosition(center, t0);
      expect(w.check(now: t0.add(const Duration(seconds: 59)), connected: true, trackerId: 't'), isNull);
      expect(w.check(now: t0.add(const Duration(seconds: 61)), connected: false, trackerId: 't'), isNull);
      final e = w.check(now: t0.add(const Duration(seconds: 61)), connected: true, trackerId: 't');
      expect(e, isA<TrackerOffline>());
      expect(e!.lastPosition, center);
      expect(w.check(now: t0.add(const Duration(seconds: 120)), connected: true, trackerId: 't'), isNull);
    });

    test('nothing is evaluated before the first position', () {
      expect(OfflineWatchdog().check(now: t0, connected: true, trackerId: 't'), isNull);
    });
  });
}
