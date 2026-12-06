import 'package:app/app/core/time/clock.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/entities/broker_config.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/telemetry_message.dart';
import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/domain/repositories/settings_repository.dart';
import 'package:app/app/domain/services/geofence_monitor.dart';
import 'package:app/app/domain/services/offline_watchdog.dart';
import 'package:app/app/domain/usecases/monitoring/check_tracker_silence.dart';
import 'package:app/app/domain/usecases/monitoring/configure_geofence.dart';
import 'package:app/app/domain/usecases/monitoring/evaluate_position.dart';
import 'package:app/app/domain/usecases/monitoring/recenter_geofence.dart';
import 'package:app/app/domain/usecases/settings/load_settings.dart';
import 'package:app/app/domain/usecases/settings/save_settings.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/services/tracker_monitor.dart';
import 'package:flutter_test/flutter_test.dart';

import 'telemetry_session_test.dart';

class _FakeClock implements Clock {
  _FakeClock(this.value);

  DateTime value;

  @override
  DateTime now() => value;
}

class _MemorySettings implements SettingsRepository {
  _MemorySettings(this.value);

  AppSettings value;

  @override
  Future<AppSettings> load() async => value;

  @override
  Future<void> save(AppSettings settings) async => value = settings;
}

const _settings = AppSettings(
  brokerHost: 'broker',
  username: 'u',
  password: 'p',
  topic: 'rastreador',
  radiusMeters: 500,
  alertPhone: '',
  mapProviderId: 'osm',
);

void main() {
  test('raises LeftGeofence and TrackerOffline; recenter needs a position', () async {
    final repo = FakeTelemetryRepository();
    final telemetry = sessionFor(repo);
    final clock = _FakeClock(DateTime(2026, 12, 5, 19));
    final settingsRepo = _MemorySettings(_settings);
    final settings =
        SettingsStore(initial: _settings, loadSettings: LoadSettings(settingsRepo), saveSettings: SaveSettings(settingsRepo));
    final geofence = GeofenceMonitor();
    final watchdog = OfflineWatchdog();
    final monitor = TrackerMonitor(
      telemetry: telemetry,
      settings: settings,
      geofence: geofence,
      evaluatePosition: EvaluatePosition(geofence, watchdog),
      checkTrackerSilence: CheckTrackerSilence(watchdog, clock),
      recenterGeofence: RecenterGeofence(geofence),
      setGeofenceRadius: SetGeofenceRadius(geofence),
      resetAlerts: ResetMonitoringAlerts(geofence, watchdog),
      tick: const Duration(milliseconds: 10),
    );
    final events = <TrackerEvent>[];
    monitor.events.listen(events.add);

    monitor.recenterOnTracker();
    expect(monitor.state.notice, contains('Ainda não há posição'));

    await telemetry.connect(const BrokerConfig(host: 'broker', username: 'u', password: 'p', topic: 'rastreador'));
    repo.messageCtrl.add(TelemetryMessage(
        topic: 'rastreador', raw: '', receivedAt: clock.value, position: const GeoPoint(-7.5609, -35.002)));
    await Future<void>.delayed(const Duration(milliseconds: 5));
    repo.messageCtrl.add(TelemetryMessage(
        topic: 'rastreador',
        raw: '',
        receivedAt: clock.value.add(const Duration(seconds: 1)),
        position: const GeoPoint(-7.57, -35.002)));
    await Future<void>.delayed(const Duration(milliseconds: 30));
    expect(events.whereType<LeftGeofence>().length, 1);
    expect(monitor.state.breached, isTrue);

    clock.value = clock.value.add(const Duration(seconds: 70));
    await Future<void>.delayed(const Duration(milliseconds: 40));
    expect(events.whereType<TrackerOffline>().length, 1);

    await settings.update((s) => s.copyWith(radiusMeters: 2000));
    await Future<void>.delayed(Duration.zero);
    expect(monitor.state.radiusMeters, 2000);

    await monitor.close();
    await telemetry.close();
    await settings.close();
  });
}
