import 'dart:async';
import 'dart:io';
import 'dart:math';

import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:mqtt_client/mqtt_client.dart';
import 'package:mqtt_client/mqtt_server_client.dart';

import '../domain/entities/broker_config.dart';
import '../domain/entities/connection_status.dart';
import '../domain/entities/telemetry_message.dart';
import '../domain/parsers/position_parser.dart';
import '../domain/repositories/telemetry_repository.dart';

/// Cria o cliente MQTT (injetável para testes).
typedef MqttClientFactory = MqttServerClient Function(String host, String clientId, int port);

MqttServerClient _defaultFactory(String host, String clientId, int port) =>
    MqttServerClient.withPort(host, clientId, port);

/// Adaptador MQTT (TLS) do [TelemetryRepository], usando `mqtt_client`.
class MqttTelemetryRepository implements TelemetryRepository {
  MqttTelemetryRepository({
    required PositionParser parser,
    required Logger logger,
    Clock clock = const SystemClock(),
    MqttClientFactory clientFactory = _defaultFactory,
  })  : _parser = parser,
        _logger = logger,
        _clock = clock,
        _clientFactory = clientFactory;

  final PositionParser _parser;
  final Logger _logger;
  final Clock _clock;
  final MqttClientFactory _clientFactory;

  final StreamController<ConnectionStatus> _statusController = StreamController.broadcast();
  final StreamController<TelemetryMessage> _messageController = StreamController.broadcast();

  MqttServerClient? _client;
  StreamSubscription<List<MqttReceivedMessage<MqttMessage>>>? _updates;
  ConnectionStatus _status = ConnectionStatus.disconnected;

  /// Geração da conexão: cada connect()/disconnect() a incrementa. Uma
  /// conexão que termina depois de substituída é descartada, e eventos de
  /// clientes antigos são ignorados (evita derrubar a conexão nova).
  int _generation = 0;

  /// Sufixo do Client ID, fixo durante a execução do aplicativo: dois
  /// aparelhos com o mesmo usuário não derrubam mais um ao outro.
  final String _clientSuffix = _randomSuffix();

  static String _randomSuffix() {
    final rnd = Random.secure();
    return List.generate(4, (_) => rnd.nextInt(256).toRadixString(16).padLeft(2, '0')).join();
  }

  @override
  Stream<ConnectionStatus> get status => _statusController.stream;

  @override
  Stream<TelemetryMessage> get messages => _messageController.stream;

  @override
  ConnectionStatus get currentStatus => _status;

  void _setStatus(ConnectionStatus value) {
    if (_status == value) return;
    _status = value;
    if (!_statusController.isClosed) _statusController.add(value);
  }

  @override
  Future<Result<void>> connect(BrokerConfig config) async {
    final generation = ++_generation;
    await _teardown();
    final clientId = '${config.clientId}-app-$_clientSuffix';
    _logger.info('Conectando ao broker: $config (Client ID $clientId)');
    _setStatus(ConnectionStatus.connecting);

    final client = _clientFactory(config.host, clientId, config.port)
      ..secure = true
      ..securityContext = SecurityContext.defaultContext
      ..keepAlivePeriod = config.keepAliveSeconds
      ..connectTimeoutPeriod = config.connectTimeout.inMilliseconds
      ..onDisconnected = (() => _onDisconnected(generation));
    client.logging(on: false);
    client.onConnected = () => _logger.info('Evento MQTT: conectado');
    client.onSubscribed = (topic) => _logger.info('Assinatura confirmada: $topic');
    client.pongCallback = () => _logger.info('PONG recebido do broker');
    _client = client;

    bool superseded() => generation != _generation;

    try {
      await client.connect(config.username, config.password);
    } on Exception catch (e, s) {
      if (superseded()) return _discard(client);
      _logger.error('Falha ao conectar no broker', e, s);
      await disconnect();
      return Failure('Erro de conexão: $e', e);
    }
    if (superseded()) return _discard(client);

    final state = client.connectionStatus?.state;
    if (state != MqttConnectionState.connected) {
      final code = client.connectionStatus?.returnCode;
      _logger.error('Conexão recusada. Estado: $state | Código: $code');
      await disconnect();
      return Failure('Falha ao conectar. Estado: $state | Código: $code');
    }

    _logger.info('Conectado; assinando o tópico ${config.topic}');
    client.subscribe(config.topic, MqttQos.atMostOnce);
    _updates = client.updates?.listen(
      _onMessages,
      onError: (Object e) => _logger.error('Erro no fluxo de mensagens MQTT', e),
      cancelOnError: false,
    );
    _setStatus(ConnectionStatus.connected);
    return const Success(null);
  }

  /// Encerra um cliente cuja conexão foi substituída ou cancelada.
  Result<void> _discard(MqttServerClient client) {
    _logger.warn('Conexão anterior descartada (substituída ou cancelada)');
    try {
      client.disconnect();
    } catch (_) {}
    return const Failure('Conexão cancelada');
  }

  void _onMessages(List<MqttReceivedMessage<MqttMessage>> batch) {
    for (final received in batch) {
      final message = received.payload;
      if (message is! MqttPublishMessage) continue;
      final raw = MqttPublishPayload.bytesToStringAsString(message.payload.message);
      final position = _parser.parse(raw);
      _logger.info('Mensagem em ${received.topic}: $raw');
      if (position == null) _logger.warn('Formato de posição não reconhecido');
      if (!_messageController.isClosed) {
        _messageController.add(TelemetryMessage(
          topic: received.topic,
          raw: raw,
          receivedAt: _clock.now(),
          position: position,
        ));
      }
    }
  }

  void _onDisconnected(int generation) {
    if (generation != _generation) return; // cliente antigo: ignora
    _logger.warn('Evento MQTT: desconectado pelo broker ou pela rede');
    _setStatus(ConnectionStatus.disconnected);
  }

  @override
  Future<void> disconnect() async {
    _generation++;
    await _teardown();
    _setStatus(ConnectionStatus.disconnected);
  }

  Future<void> _teardown() async {
    await _updates?.cancel();
    _updates = null;
    final client = _client;
    _client = null;
    if (client != null) {
      try {
        client.disconnect();
      } catch (e) {
        _logger.error('Erro ao desconectar', e);
      }
    }
  }

  @override
  Future<void> dispose() async {
    await disconnect();
    await _statusController.close();
    await _messageController.close();
  }
}
