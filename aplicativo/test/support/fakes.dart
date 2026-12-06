import 'dart:async';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/time/clock.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/repositories/settings_repository.dart';
import 'package:app/app/domain/entities/broker_config.dart';
import 'package:app/app/domain/entities/connection_status.dart';
import 'package:app/app/domain/entities/device_message.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/domain/repositories/herd_registry.dart';
import 'package:app/app/domain/repositories/herd_repository.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';

/// In-memory broker connection for tests.
class FakeTelemetryRepository implements TelemetryRepository {
  FakeTelemetryRepository({this.result = const Success(null), this.delay = Duration.zero});

  final Result<void> result;
  final Duration delay;
  int connects = 0;
  final statusCtrl = StreamController<ConnectionStatus>.broadcast();
  final deviceCtrl = StreamController<DeviceMessage>.broadcast();
  final registryCtrl = StreamController<RegistryRecord>.broadcast();
  final published = <(String, String, bool)>[];
  Result<void> publishResult = const Success(null);
  Set<String>? followed;

  @override
  Stream<ConnectionStatus> get status => statusCtrl.stream;
  @override
  Stream<DeviceMessage> get deviceMessages => deviceCtrl.stream;
  @override
  Stream<RegistryRecord> get registryRecords => registryCtrl.stream;
  @override
  ConnectionStatus get currentStatus => ConnectionStatus.disconnected;

  @override
  Future<Result<void>> connect(BrokerConfig config) async {
    connects++;
    await Future<void>.delayed(delay);
    return result;
  }

  @override
  Future<void> disconnect() async {}
  @override
  Future<void> dispose() async {}

  @override
  Future<Result<void>> publish(String topic, String payload, {bool retain = false}) async {
    published.add((topic, payload, retain));
    return publishResult;
  }

  @override
  Future<void> followDevices(Set<String>? deviceIds) async => followed = deviceIds;
}

/// Herd kept in memory.
class MemoryHerdRepository implements HerdRepository {
  final trackersById = <String, Tracker>{};
  final areasById = <String, Area>{};
  final teamsById = <String, Team>{};

  @override
  Future<List<Tracker>> trackers() async => trackersById.values.toList();
  @override
  Future<void> saveTracker(Tracker t) async => trackersById[t.id] = t;
  @override
  Future<void> removeTracker(String id) async => trackersById.remove(id);
  @override
  Future<List<Area>> areas() async => areasById.values.toList();
  @override
  Future<void> saveArea(Area a) async => areasById[a.id] = a;
  @override
  Future<void> removeArea(String id) async => areasById.remove(id);
  @override
  Future<List<Team>> teams() async => teamsById.values.toList();
  @override
  Future<void> saveTeam(Team t) async => teamsById[t.id] = t;
  @override
  Future<void> removeTeam(String id) async => teamsById.remove(id);
}

/// Shared register that records writes and lets tests push remote changes.
class FakeHerdRegistry implements HerdRegistry {
  final changesCtrl = StreamController<RegistryChange>.broadcast();
  final puts = <Object>[];

  @override
  Stream<RegistryChange> get changes => changesCtrl.stream;
  @override
  Future<void> start() async {}
  @override
  Future<Result<void>> putTracker(Tracker t) async => _put(t);
  @override
  Future<Result<void>> removeTracker(String id) async => _put('-t$id');
  @override
  Future<Result<void>> putArea(Area a) async => _put(a);
  @override
  Future<Result<void>> removeArea(String id) async => _put('-a$id');
  @override
  Future<Result<void>> putTeam(Team t) async => _put(t);
  @override
  Future<Result<void>> removeTeam(String id) async => _put('-e$id');
  @override
  Future<Result<void>> putUser(UserAccess u) async => _put(u);
  @override
  Future<Result<void>> removeUser(String id) async => _put('-u$id');
  @override
  Future<Result<void>> putSupervision(List<String> phones) async => _put(phones);

  Result<void> _put(Object o) {
    puts.add(o);
    return const Success(null);
  }
}

/// Settings kept in memory.
class MemorySettingsRepository implements SettingsRepository {
  MemorySettingsRepository(this.value);
  AppSettings value;
  @override
  Future<AppSettings> load() async => value;
  @override
  Future<void> save(AppSettings settings) async => value = settings;
}

/// Time controlled by the test.
class TestClock implements Clock {
  TestClock(this.value);
  DateTime value;
  @override
  DateTime now() => value;
}
