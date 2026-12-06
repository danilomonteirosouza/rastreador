import 'dart:async';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/broker_config.dart';
import 'package:app/app/domain/entities/connection_status.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/telemetry_message.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';
import 'package:app/app/domain/usecases/telemetry/connect_to_broker.dart';
import 'package:app/app/domain/usecases/telemetry/disconnect_from_broker.dart';
import 'package:app/app/domain/usecases/telemetry/watch_telemetry.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:flutter_test/flutter_test.dart';

class FakeTelemetryRepository implements TelemetryRepository {
  FakeTelemetryRepository({this.result = const Success(null), this.delay = Duration.zero});

  final Result<void> result;
  final Duration delay;
  int connects = 0;
  final statusCtrl = StreamController<ConnectionStatus>.broadcast();
  final messageCtrl = StreamController<TelemetryMessage>.broadcast();

  @override
  Stream<ConnectionStatus> get status => statusCtrl.stream;
  @override
  Stream<TelemetryMessage> get messages => messageCtrl.stream;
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
}

TelemetrySession sessionFor(FakeTelemetryRepository repo) => TelemetrySession(
      connectToBroker: ConnectToBroker(repo),
      disconnectFromBroker: DisconnectFromBroker(repo),
      watchTelemetry: WatchTelemetry(repo),
    );

void main() {
  const config = BrokerConfig(host: 'broker', username: 'u', password: 'p', topic: 'rastreador');

  test('connects and reports success', () async {
    final s = sessionFor(FakeTelemetryRepository());
    await s.connect(config);
    expect(s.state.status, ConnectionStatus.connected);
    expect(s.state.notice, contains('Conectado'));
    await s.close();
  });

  test('failure goes back to disconnected with the error message', () async {
    final s = sessionFor(FakeTelemetryRepository(result: const Failure('recusado')));
    await s.connect(config);
    expect(s.state.status, ConnectionStatus.disconnected);
    expect(s.state.notice, 'recusado');
    await s.close();
  });

  test('incomplete configuration never reaches the repository', () async {
    final repo = FakeTelemetryRepository();
    final s = sessionFor(repo);
    await s.connect(const BrokerConfig(host: '', username: 'u', password: 'p', topic: 'rastreador'));
    expect(repo.connects, 0);
    await s.close();
  });

  test('repeated connect taps open a single connection', () async {
    final repo = FakeTelemetryRepository(delay: const Duration(milliseconds: 50));
    final s = sessionFor(repo);
    await Future.wait([s.connect(config), s.connect(config), s.connect(config)]);
    expect(repo.connects, 1);
    await s.close();
  });

  test('while connected only disconnecting is allowed', () async {
    final repo = FakeTelemetryRepository();
    final s = sessionFor(repo);
    await s.connect(config);
    await s.connect(config);
    expect(repo.connects, 1);
    await s.disconnect();
    await s.connect(config);
    expect(repo.connects, 2);
    await s.close();
  });

  test('messages update the latest position and raw text', () async {
    final repo = FakeTelemetryRepository();
    final s = sessionFor(repo);
    final at = DateTime(2026, 12, 5, 19);
    repo.messageCtrl.add(TelemetryMessage(
        topic: 'rastreador', raw: 'latitude: -7.5, longitude: -35', receivedAt: at, position: const GeoPoint(-7.5, -35)));
    repo.messageCtrl.add(TelemetryMessage(topic: 'rastreador', raw: 'free text', receivedAt: at));
    await Future<void>.delayed(Duration.zero);
    expect(s.state.lastPosition, const GeoPoint(-7.5, -35));
    expect(s.state.lastRaw, 'free text');
    await s.close();
  });
}
