import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/entities/device_ack.dart';
import 'package:app/app/domain/entities/device_message.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/domain/repositories/herd_registry.dart';
import 'package:app/app/presentation/services/access_sync.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/shared/herd/health_style.dart';
import 'package:flutter_test/flutter_test.dart';


import '../../support/herd_rig.dart';

void main() {
  const logger = SilentLogger();
  logger.toString();

  test('a new board shows up as discovered and is shared once added', () async {
    final r = Rig();
    await r.start();
    await r.send(DeviceInfoReceived('c82e', r.clock.value, const DeviceInfo(id: 'c82e', model: 'T-Call', firmware: '4.0.0')));
    expect(r.herd.state.discovered.single.id, 'c82e');

    const area = Area(id: 'p1', name: 'Pasto 1', center: GeoPoint(-7.58, -35.05), radiusMeters: 500);
    await r.herd.addTracker(id: 'c82e', name: 'Mimosa', colorIndex: 0, area: area);
    expect(r.herd.state.discovered, isEmpty);
    expect(r.herd.state.trackers.single.tracker.name, 'Mimosa');
    expect(r.registry.puts.whereType<Tracker>().single.areaId, 'p1');
    expect(r.local.trackersById['c82e']!.name, 'Mimosa');
    await r.close();
  });

  test('positions raise named events and mark the animal outside', () async {
    final r = Rig();
    await r.start();
    const area = Area(id: 'p1', name: 'Pasto 1', center: GeoPoint(-7.58, -35.05), radiusMeters: 500);
    await r.herd.addTracker(id: 'c82e', name: 'Mimosa', colorIndex: 0, area: area);
    final events = <TrackerEvent>[];
    r.herd.events.listen(events.add);
    await r.send(DevicePositionReceived('c82e', r.clock.value, const GeoPoint(-7.5805, -35.0505)));
    await r.send(DevicePositionReceived('c82e', r.clock.value, const GeoPoint(-7.594, -35.05)));
    expect(events.single, isA<LeftGeofence>());
    expect(events.single.displayName, 'Mimosa');
    expect(r.herd.state.trackers.single.health, TrackerHealth.outside);
    await r.close();
  });

  test('changes made on another phone arrive through the shared register', () async {
    final r = Rig();
    await r.start();
    r.registry.changesCtrl.add(TrackerChanged('aa02', Tracker(id: 'aa02', name: 'Estrela', colorIndex: 1, createdAt: r.clock.value)));
    r.registry.changesCtrl.add(const TeamChanged('e1', Team(id: 'e1', name: 'Retiro Norte', phone: '5581999999999')));
    await Future<void>.delayed(const Duration(milliseconds: 10));
    expect(r.herd.state.trackers.single.tracker.name, 'Estrela');
    expect(r.herd.state.teams.single.name, 'Retiro Norte');
    expect(r.local.trackersById.containsKey('aa02'), isTrue);
    await r.close();
  });

  test('an employee only sees and follows the animals of the team', () async {
    final r = Rig(settings: Rig.base.copyWith(role: AppRole.employee, teamId: 'e1'));
    r.local.trackersById['a1'] = Tracker(id: 'a1', name: 'Mimosa', colorIndex: 0, teamId: 'e1', createdAt: r.clock.value);
    r.local.trackersById['a2'] = Tracker(id: 'a2', name: 'Estrela', colorIndex: 1, teamId: 'e2', createdAt: r.clock.value);
    await r.start();
    expect(r.herd.state.trackers.map((t) => t.tracker.name), ['Mimosa']);
    expect(r.repo.followed, {'a1'});
    await r.close();
  });

  test('whole-herd commands go to every board with that output', () async {
    final r = Rig();
    for (final id in ['a1', 'a2', 'a3']) {
      r.local.trackersById[id] = Tracker(id: id, name: id, colorIndex: 0, createdAt: r.clock.value);
    }
    await r.start();
    final sirene = OutputState(spec: OutputSpec.named('Sirene', 32));
    await r.send(DevicePortsReceived('a1', r.clock.value, PortMap(used: [sirene])));
    await r.send(DevicePortsReceived('a2', r.clock.value, PortMap(used: [sirene])));
    await r.send(DevicePortsReceived('a3', r.clock.value, const PortMap(free: [32])));
    final n = await r.herd.switchOutput(command: 'ligarSirene', pulseSeconds: 10);
    expect(n, 2);
    expect(r.repo.published.where((p) => p.$1.endsWith('/cmd')).map((p) => '${p.$1} ${p.$2}'),
        ['rastreador/a1/cmd ligarSirene:10', 'rastreador/a2/cmd ligarSirene:10']);
    await r.close();
  });

  test('users and supervision phones come from the shared register', () async {
    final r = Rig();
    await r.start();
    r.registry.changesCtrl.add(const UserChanged('ana@x.com', UserAccess(email: 'ana@x.com', role: AppRole.employee, teamId: 'e1')));
    r.registry.changesCtrl.add(const SupervisionChanged(['5581922222222']));
    await Future<void>.delayed(const Duration(milliseconds: 10));
    expect(r.herd.state.userByEmail('ANA@x.com')!.teamId, 'e1');
    expect(r.herd.state.supervision, ['5581922222222']);
    await r.herd.saveSupervision(['5581933333333', '5581933333333', '']);
    expect(r.registry.puts.last, ['5581933333333']);
    await r.close();
  });

  test('the only Admin cannot be removed or demoted', () async {
    final r = Rig();
    await r.start();
    const admin = UserAccess(email: 'chefe@x.com', role: AppRole.admin);
    await r.herd.saveUser(admin);
    expect(await r.herd.saveUser(admin.copyWith(role: AppRole.manager)), isA<Failure<void>>());
    expect(await r.herd.removeUser(admin.id), isA<Failure<void>>());
    await r.herd.saveUser(const UserAccess(email: 'outro@x.com', role: AppRole.admin));
    expect(await r.herd.removeUser(admin.id), isA<Success<void>>());
    await r.close();
  });

  test('profile: from the register; first user of an empty register is the Admin; unknown waits', () {
    const users = [UserAccess(email: 'ana@x.com', role: AppRole.employee, teamId: 'e1')];
    expect(AccessSync.resolve(users: users, email: 'Ana@X.com', synced: false), (AppRole.employee, 'e1'));
    expect(AccessSync.resolve(users: const [], email: 'z@x.com', synced: false), isNull);
    expect(AccessSync.resolve(users: const [], email: 'z@x.com', synced: true), (AppRole.admin, ''));
    expect(AccessSync.resolve(users: users, email: 'z@x.com', synced: true), (AppRole.employee, ''));
  });

  test('the network report reaches the animal; labels say "Conectada"/"Sem área" when not in an area', () async {
    final r = Rig();
    r.local.trackersById['a1'] = Tracker(id: 'a1', name: 'Mimosa', colorIndex: 0, createdAt: r.clock.value);
    await r.start();
    await r.send(DeviceStatusReceived('a1', r.clock.value, online: true));
    expect(r.herd.state.byId('a1')!.statusLabel, 'Conectada');
    await r.send(DevicePositionReceived('a1', r.clock.value, const GeoPoint(-7.58, -35.05)));
    expect(r.herd.state.byId('a1')!.statusLabel, 'Sem área');
    await r.send(DeviceNetworkReport('a1', r.clock.value, '{"type":"network_status","summary":"4G VIVO: connected"}'));
    expect(r.herd.state.byId('a1')!.network!.summary, '4G VIVO: connected');
    expect(r.herd.state.notice, 'Mimosa: 4G VIVO: connected');
    await r.close();
  });

  test('a partial SMS acknowledgment says who received it', () {
    const ack = DeviceAck(command: 'sms', status: 'partial', detail: 'geofence alert sent to ***3033, ***4051; 1 not sent: x');
    expect(HerdSession.smsNotice('Mimosa', ack), 'Mimosa: a placa enviou o SMS só para ***3033, ***4051; os outros falharam');
  });

  test('SMS acknowledgments become notices with the animal name', () async {
    final r = Rig();
    r.local.trackersById['a1'] = Tracker(id: 'a1', name: 'Mimosa', colorIndex: 0, createdAt: r.clock.value);
    await r.start();
    await r.send(DeviceAckReceived('a1', r.clock.value, const DeviceAck(command: 'sms', status: 'ok', detail: 'geofence alert sent to ***3033')));
    expect(r.herd.state.notice, 'Mimosa: a placa enviou o SMS de alerta (saiu da área) para ***3033');
    await r.close();
  });
}
