import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:bovitrace_monitoring/bovitrace_monitoring.dart';
import 'package:flutter_test/flutter_test.dart';

class _FakeClock implements Clock {
  _FakeClock(this.value);

  DateTime value;

  @override
  DateTime now() => value;
}

void main() {
  const center = GeoPoint(-7.5609, -35.0020);
  const inside = GeoPoint(-7.5620, -35.0020); // ~120 m
  const outside = GeoPoint(-7.5700, -35.0020); // ~1 km

  group('GeofenceMonitor', () {
    test('a primeira posição define o centro e não gera alerta', () {
      final m = GeofenceMonitor();
      expect(m.onPosition(center, trackerId: 't'), isNull);
      expect(m.center, center);
    });

    test('sair gera um único LeftGeofence; voltar gera ReturnedToGeofence', () {
      final m = GeofenceMonitor(center: center);
      expect(m.onPosition(inside, trackerId: 't'), isNull);
      final left = m.onPosition(outside, trackerId: 't');
      expect(left, isA<LeftGeofence>());
      expect((left! as LeftGeofence).distanceMeters, closeTo(1000, 20));
      expect(m.onPosition(outside, trackerId: 't'), isNull, reason: 'não repete o alerta');
      expect(m.onPosition(inside, trackerId: 't'), isA<ReturnedToGeofence>());
      expect(m.onPosition(outside, trackerId: 't'), isA<LeftGeofence>(), reason: 'rearmado após voltar');
    });

    test('raio zero desativa a verificação', () {
      final m = GeofenceMonitor(center: center, radiusMeters: 0);
      expect(m.onPosition(outside, trackerId: 't'), isNull);
      expect(m.geofence, isNull);
    });

    test('recentrar rearma o alerta', () {
      final m = GeofenceMonitor(center: center);
      expect(m.onPosition(outside, trackerId: 't'), isA<LeftGeofence>());
      m.recenter(outside);
      expect(m.onPosition(outside, trackerId: 't'), isNull);
      expect(m.isOutside, isFalse);
    });
  });

  group('OfflineWatchdog', () {
    final t0 = DateTime(2026, 12, 5, 19);

    test('alerta uma vez após 60 s sem posição, só se conectado', () {
      final w = OfflineWatchdog()..onPosition(center, t0);
      expect(w.check(now: t0.add(const Duration(seconds: 59)), connected: true, trackerId: 't'), isNull);
      expect(w.check(now: t0.add(const Duration(seconds: 61)), connected: false, trackerId: 't'), isNull);
      final e = w.check(now: t0.add(const Duration(seconds: 61)), connected: true, trackerId: 't');
      expect(e, isA<TrackerOffline>());
      expect(e!.lastPosition, center);
      expect(w.check(now: t0.add(const Duration(seconds: 120)), connected: true, trackerId: 't'), isNull);
    });

    test('nada é avaliado antes da primeira posição', () {
      expect(OfflineWatchdog().check(now: t0, connected: true, trackerId: 't'), isNull);
    });
  });

  group('MonitoringBloc', () {
    test('publica LeftGeofence e TrackerOffline em trackerEvents', () async {
      final clock = _FakeClock(DateTime(2026, 12, 5, 19));
      final bloc = MonitoringBloc(clock: clock, tickInterval: const Duration(milliseconds: 10));
      final events = <TrackerEvent>[];
      final sub = bloc.trackerEvents.listen(events.add);

      bloc.add(const MonitoringConnectionChanged(connected: true, trackerId: 'rastreador'));
      bloc.add(MonitoringPositionReceived(position: center, trackerId: 'rastreador', at: clock.value));
      bloc.add(MonitoringPositionReceived(position: outside, trackerId: 'rastreador', at: clock.value));
      await Future<void>.delayed(const Duration(milliseconds: 30));
      expect(events.single, isA<LeftGeofence>());
      expect(bloc.state.center, center);

      clock.value = clock.value.add(const Duration(seconds: 61));
      await Future<void>.delayed(const Duration(milliseconds: 40));
      expect(events.last, isA<TrackerOffline>());
      expect(events.whereType<TrackerOffline>().length, 1);

      await sub.cancel();
      await bloc.close();
    });

    test('recentrar sem posição avisa o usuário', () async {
      final bloc = MonitoringBloc();
      bloc.add(const MonitoringRecenterRequested());
      await Future<void>.delayed(Duration.zero);
      expect(bloc.state.notice, contains('Ainda não há posição'));
      await bloc.close();
    });

    test('raio inválido volta ao padrão de 500 m', () async {
      final bloc = MonitoringBloc();
      bloc.add(const MonitoringRadiusChanged(-3));
      await Future<void>.delayed(Duration.zero);
      expect(bloc.state.radiusMeters, 500);
      await bloc.close();
    });
  });
}
