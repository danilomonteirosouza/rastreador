import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/data/repositories/mqtt_herd_registry.dart';
import 'package:app/app/domain/entities/device_ack.dart';
import 'package:app/app/domain/entities/device_message.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/presentation/services/server_migration.dart';
import 'package:flutter_test/flutter_test.dart';

import '../../support/fakes.dart';
import '../../support/herd_rig.dart';

void main() {
  late Rig rig;
  late FakeTelemetryRepository probe;

  ServerMigration migration({Duration timeout = const Duration(seconds: 2)}) => ServerMigration(
        probeFactory: () => probe,
        registryOnBroker: (t, root) => MqttHerdRegistry(telemetry: t, root: () => root),
        telemetry: rig.telemetry,
        herd: rig.herd,
        settings: rig.store,
        deviceConfigs: () => const {},
        logger: const SilentLogger(),
        clock: rig.clock,
        arrivalTimeout: timeout,
      );

  final target = Rig.base.copyWith(brokerHost: 'novo.emqxsl.com', username: 'n', password: 'np', brokerPresetId: 'emqx');

  Future<void> boardsOnline(List<String> ids) async {
    for (final id in ids) {
      rig.local.trackersById[id] = Tracker(id: id, name: 'Boi $id', colorIndex: 0, createdAt: rig.clock.value);
    }
    await rig.start();
    for (final id in ids) {
      await rig.send(DeviceStatusReceived(id, rig.clock.value, online: true));
    }
  }

  setUp(() {
    rig = Rig();
    probe = FakeTelemetryRepository();
  });
  tearDown(() => rig.close());

  test('a refused new server changes nothing', () async {
    probe = FakeTelemetryRepository(result: const Failure('senha errada'));
    await boardsOnline(['a1']);
    final m = migration();
    await m.run(target);
    expect(m.state.step, MigrationStep.failed);
    expect(m.state.message, contains('Nada foi alterado'));
    expect(rig.repo.published.where((p) => p.$1.endsWith('/setup')), isEmpty);
    expect(rig.store.state.brokerHost, 'h');
  });

  test('boards move first; the app switches only after every online board arrived', () async {
    await boardsOnline(['a1', 'a2']);
    final m = migration();
    final run = m.run(target);
    await Future<void>.delayed(const Duration(milliseconds: 20));
    // The setup went to both boards on the CURRENT server, with port/TLS.
    final setups = rig.repo.published.where((p) => p.$1.endsWith('/setup')).toList();
    expect(setups.map((p) => p.$1), ['rastreador/a1/setup', 'rastreador/a2/setup']);
    expect(setups.first.$2, contains('"host":"novo.emqxsl.com"'));
    expect(rig.store.state.brokerHost, 'h', reason: 'the app has not switched yet');
    // The register is already on the new server.
    expect(probe.published.where((p) => p.$1.startsWith('rastreador/_registro/animais/')).length, 2);

    probe.deviceCtrl.add(DeviceStatusReceived('a1', rig.clock.value, online: true));
    probe.deviceCtrl.add(DeviceInfoReceived('a2', rig.clock.value, const DeviceInfo(id: 'a2')));
    await run;
    expect(m.state.step, MigrationStep.done);
    expect(m.state.count(BoardMove.arrived), 2);
    expect(rig.store.state.brokerHost, 'novo.emqxsl.com');
    expect(rig.store.state.password, 'np');
    expect(rig.repo.connects, 2, reason: 'reconnected on the new server');
    // The retained orders (with the new password) were removed from the old server.
    expect(rig.repo.published.where((p) => p.$1.endsWith('/setup') && p.$2.isEmpty).length, 2);
  });

  test('a board that does not arrive undoes everything', () async {
    await boardsOnline(['a1', 'a2']);
    final m = migration(timeout: const Duration(milliseconds: 200));
    final run = m.run(target);
    await Future<void>.delayed(const Duration(milliseconds: 20));
    probe.deviceCtrl.add(DeviceStatusReceived('a1', rig.clock.value, online: true));
    await run;
    expect(m.state.step, MigrationStep.failed);
    expect(m.state.boards, {'a1': BoardMove.arrived, 'a2': BoardMove.waiting});
    // a1 is sent back from the new server (not retained); a2's order is cancelled on the old one.
    final back = probe.published.singleWhere((p) => p.$1 == 'rastreador/a1/setup');
    expect(back.$2, contains('"host":"h"'));
    expect(back.$3, isFalse);
    expect(rig.repo.published.last, ('rastreador/a2/setup', '', true));
    expect(rig.store.state.brokerHost, 'h');
  });

  test('a board that rolls back by itself stops the switch early', () async {
    await boardsOnline(['a1']);
    final m = migration(timeout: const Duration(seconds: 30));
    final run = m.run(target);
    await Future<void>.delayed(const Duration(milliseconds: 20));
    await rig.send(DeviceAckReceived('a1', rig.clock.value, const DeviceAck(command: 'setup', status: 'rolled_back', detail: 'x')));
    await run.timeout(const Duration(seconds: 5));
    expect(m.state.step, MigrationStep.failed);
    expect(m.state.boards['a1'], BoardMove.failed);
  });

  test('offline boards follow later; the same server is refused', () async {
    rig.local.trackersById['z'] = Tracker(id: 'z', name: 'Z', colorIndex: 0, createdAt: rig.clock.value);
    await rig.start();
    final m = migration();
    await m.run(Rig.base);
    expect(m.state.message, 'É o mesmo servidor em uso.');
    await m.run(target);
    expect(m.state.step, MigrationStep.done);
    expect(m.state.boards['z'], BoardMove.later);
    expect(rig.repo.published.where((p) => p.$1 == 'rastreador/z/setup' && p.$2.isNotEmpty), isNotEmpty,
        reason: 'retained on the old server for when it comes back');
  });
}
