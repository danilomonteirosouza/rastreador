import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/entities/device_message.dart';
import 'package:app/app/domain/services/herd_monitor.dart';
import 'package:app/app/domain/usecases/herd/manage_herd.dart';
import 'package:app/app/domain/usecases/settings/load_settings.dart';
import 'package:app/app/domain/usecases/settings/save_settings.dart';
import 'package:app/app/domain/usecases/telemetry/connect_to_broker.dart';
import 'package:app/app/domain/usecases/telemetry/device_outputs.dart';
import 'package:app/app/domain/usecases/telemetry/disconnect_from_broker.dart';
import 'package:app/app/domain/usecases/telemetry/send_device_command.dart';
import 'package:app/app/domain/usecases/telemetry/watch_telemetry.dart';
import 'package:app/app/domain/entities/broker_config.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';

import 'fakes.dart';

class Rig {
  Rig({AppSettings? settings}) {
    final s = settings ?? base;
    store = SettingsStore(initial: s, loadSettings: LoadSettings(MemorySettingsRepository(s)), saveSettings: SaveSettings(MemorySettingsRepository(s)));
    telemetry = TelemetrySession(connectToBroker: ConnectToBroker(repo), disconnectFromBroker: DisconnectFromBroker(repo), watchTelemetry: WatchTelemetry(repo));
    herd = HerdSession(
      watchTelemetry: WatchTelemetry(repo),
      telemetry: telemetry,
      loadHerd: LoadHerd(local),
      saveTracker: SaveTracker(local),
      removeTracker: RemoveTracker(local),
      saveArea: SaveArea(local),
      removeArea: RemoveArea(local),
      saveTeam: SaveTeam(local),
      removeTeam: RemoveTeam(local),
      sendCommand: SendDeviceCommand(repo),
      publishOutputs: PublishOutputs(repo),
      publishSetup: PublishSetup(repo),
      followDevices: FollowDevices(repo),
      registry: registry,
      settings: store,
      monitor: HerdMonitor(),
      clock: clock,
      tick: const Duration(hours: 1),
    );
  }

  static const base = AppSettings(
      brokerHost: 'h',
      username: 'u',
      password: 'p',
      topic: 'rastreador',
      radiusMeters: 500,
      alertPhone: '',
      mapProviderId: 'osm',
      role: AppRole.manager);

  final repo = FakeTelemetryRepository();
  final local = MemoryHerdRepository();
  final registry = FakeHerdRegistry();
  final clock = TestClock(DateTime(2026, 12, 6, 10));
  late final SettingsStore store;
  late final TelemetrySession telemetry;
  late final HerdSession herd;

  Future<void> start() async {
    await herd.load();
    await telemetry.connect(const BrokerConfig(host: 'h', username: 'u', password: 'p', topic: 'rastreador'));
  }

  Future<void> send(DeviceMessage m) async {
    repo.deviceCtrl.add(m);
    await Future<void>.delayed(Duration.zero);
  }

  Future<void> close() async {
    await herd.close();
    await telemetry.close();
  }
}

