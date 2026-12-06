import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/domain/services/herd_monitor.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  final t0 = DateTime(2026, 12, 6, 10);
  final mimosa = Tracker(id: 'aa01', name: 'Mimosa', colorIndex: 0, areaId: 'p1', createdAt: t0);
  const pasto = Area(id: 'p1', name: 'Pasto 1', center: GeoPoint(-7.58, -35.05), radiusMeters: 500);
  const inside = GeoPoint(-7.5805, -35.0505);
  const outside = GeoPoint(-7.594, -35.05);

  test('leaving the area raises one named event, returning re-arms it', () {
    final m = HerdMonitor();
    expect(m.onPosition(tracker: mimosa, area: pasto, position: inside, at: t0), isNull);
    final left = m.onPosition(tracker: mimosa, area: pasto, position: outside, at: t0) as LeftGeofence;
    expect(left.displayName, 'Mimosa');
    expect(left.areaName, 'Pasto 1');
    expect(m.onPosition(tracker: mimosa, area: pasto, position: outside, at: t0), isNull, reason: 'only once');
    expect(m.onPosition(tracker: mimosa, area: pasto, position: inside, at: t0), isA<ReturnedToGeofence>());
    expect(m.onPosition(tracker: mimosa, area: pasto, position: outside, at: t0), isA<LeftGeofence>());
  });

  test('animals without an area are not checked', () {
    final m = HerdMonitor();
    expect(m.onPosition(tracker: mimosa.copyWith(clearArea: true), position: outside, at: t0), isNull);
  });

  test('silence beyond the threshold raises one offline event per animal', () {
    final m = HerdMonitor(offlineThreshold: const Duration(minutes: 3));
    final estrela = Tracker(id: 'aa02', name: 'Estrela', colorIndex: 1, createdAt: t0);
    m.onPosition(tracker: mimosa, area: pasto, position: inside, at: t0);
    m.onPosition(tracker: estrela, position: inside, at: t0.add(const Duration(minutes: 2)));
    final now = t0.add(const Duration(minutes: 4));
    final events = m.checkSilence(trackers: [mimosa, estrela], now: now, connected: true);
    expect(events.map((e) => e.displayName), ['Mimosa']);
    expect(m.checkSilence(trackers: [mimosa, estrela], now: now, connected: true), isEmpty);
    expect(m.checkSilence(trackers: [mimosa], now: now, connected: false), isEmpty);
  });

  test('the broker offline (last will) raises the offline event once', () {
    final m = HerdMonitor();
    expect(m.onOffline(tracker: mimosa, now: t0), isA<TrackerOffline>());
    expect(m.onOffline(tracker: mimosa, now: t0), isNull);
  });

  test('output command words come from the output name', () {
    expect(OutputSpec.commandWord('Sirene da porteira'), 'SireneDaPorteira');
    expect(OutputSpec.commandWord('bomba d\'água'), 'BombaDagua');
    final o = OutputSpec.named('Sirene', 32, pulseSeconds: 10);
    expect([o.onCommand, o.offCommand], ['ligarSirene', 'desligarSirene']);
    expect(o.toJson(), {'name': 'Sirene', 'pin': 32, 'low': false, 'on': 'ligarSirene', 'off': 'desligarSirene', 'pulse_s': 10});
  });
}
