import 'dart:async';

import 'package:bloc_test/bloc_test.dart';
import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:bovitrace_telemetry/bovitrace_telemetry.dart';
import 'package:flutter_test/flutter_test.dart';

class _FakeRepository implements TelemetryRepository {
  _FakeRepository({this.connectResult = const Success(null)});

  final Result<void> connectResult;
  final statusCtrl = StreamController<ConnectionStatus>.broadcast();
  final messageCtrl = StreamController<TelemetryMessage>.broadcast();
  BrokerConfig? lastConfig;

  @override
  Stream<ConnectionStatus> get status => statusCtrl.stream;

  @override
  Stream<TelemetryMessage> get messages => messageCtrl.stream;

  @override
  ConnectionStatus get currentStatus => ConnectionStatus.disconnected;

  @override
  Future<Result<void>> connect(BrokerConfig config) async {
    lastConfig = config;
    return connectResult;
  }

  @override
  Future<void> disconnect() async {}

  @override
  Future<void> dispose() async {}
}

void main() {
  slowConnectTests();
  connectedGuardTests();
  const config = BrokerConfig(host: 'broker', username: 'u', password: 'p', topic: 'rastreador');

  blocTest<TelemetryBloc, TelemetryState>(
    'conecta e avisa o sucesso',
    build: () => TelemetryBloc(repository: _FakeRepository()),
    act: (b) => b.add(const TelemetryConnectRequested(config)),
    verify: (b) {
      expect(b.state.status, ConnectionStatus.connected);
      expect(b.state.topic, 'rastreador');
      expect(b.state.notice, contains('Conectado'));
    },
  );

  blocTest<TelemetryBloc, TelemetryState>(
    'falha de conexão volta a desconectado com a mensagem do erro',
    build: () => TelemetryBloc(repository: _FakeRepository(connectResult: const Failure('recusado'))),
    act: (b) => b.add(const TelemetryConnectRequested(config)),
    verify: (b) {
      expect(b.state.status, ConnectionStatus.disconnected);
      expect(b.state.notice, 'recusado');
    },
  );

  blocTest<TelemetryBloc, TelemetryState>(
    'configuração incompleta não chama o repositório',
    build: () => TelemetryBloc(repository: _FakeRepository()),
    act: (b) => b.add(const TelemetryConnectRequested(
        BrokerConfig(host: '', username: 'u', password: 'p', topic: 'rastreador'))),
    verify: (b) => expect(b.state.status, ConnectionStatus.disconnected),
  );

  test('mensagens recebidas atualizam a última posição e o texto bruto', () async {
    final repo = _FakeRepository();
    final bloc = TelemetryBloc(repository: repo);
    final at = DateTime(2026, 12, 5, 19);
    repo.messageCtrl.add(TelemetryMessage(
        topic: 'rastreador', raw: 'latitude: -7.5, longitude: -35', receivedAt: at, position: const GeoPoint(-7.5, -35)));
    repo.messageCtrl.add(TelemetryMessage(topic: 'rastreador', raw: 'texto livre', receivedAt: at));
    await Future<void>.delayed(Duration.zero);
    await Future<void>.delayed(Duration.zero);
    expect(bloc.state.lastPosition, const GeoPoint(-7.5, -35));
    expect(bloc.state.lastPositionAt, at);
    expect(bloc.state.lastRaw, 'texto livre');
    await bloc.close();
  });
}

class _SlowRepository extends _FakeRepository {
  int connects = 0;

  @override
  Future<Result<void>> connect(BrokerConfig config) async {
    connects++;
    await Future<void>.delayed(const Duration(milliseconds: 50));
    return const Success(null);
  }
}

void slowConnectTests() {
  test('toques repetidos em conectar abrem uma única conexão', () async {
    final repo = _SlowRepository();
    final bloc = TelemetryBloc(repository: repo);
    const config = BrokerConfig(host: 'broker', username: 'u', password: 'p', topic: 'rastreador');
    bloc
      ..add(const TelemetryConnectRequested(config))
      ..add(const TelemetryConnectRequested(config))
      ..add(const TelemetryConnectRequested(config));
    await Future<void>.delayed(const Duration(milliseconds: 150));
    expect(repo.connects, 1);
    expect(bloc.state.status, ConnectionStatus.connected);
    await bloc.close();
  });
}

void connectedGuardTests() {
  test('conectado: novo pedido de conexão é ignorado; desconectar libera', () async {
    final repo = _SlowRepository();
    final bloc = TelemetryBloc(repository: repo);
    const config = BrokerConfig(host: 'broker', username: 'u', password: 'p', topic: 'rastreador');
    bloc.add(const TelemetryConnectRequested(config));
    await Future<void>.delayed(const Duration(milliseconds: 100));
    bloc.add(const TelemetryConnectRequested(config));
    await Future<void>.delayed(const Duration(milliseconds: 100));
    expect(repo.connects, 1);
    bloc.add(const TelemetryDisconnectRequested());
    await Future<void>.delayed(const Duration(milliseconds: 20));
    bloc.add(const TelemetryConnectRequested(config));
    await Future<void>.delayed(const Duration(milliseconds: 100));
    expect(repo.connects, 2);
    await bloc.close();
  });
}
