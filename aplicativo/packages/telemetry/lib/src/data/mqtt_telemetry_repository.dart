import 'dart:async';
import 'dart:io';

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
  bool _disconnectRequested = false;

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
    await disconnect();
    _disconnectRequested = false;
    _logger.info('Conectando ao broker: $config');
    _setStatus(ConnectionStatus.connecting);

    final client = _clientFactory(config.host, config.clientId, config.port)
      ..secure = true
      ..securityContext = SecurityContext.defaultContext
      ..keepAlivePeriod = config.keepAliveSeconds
      ..connectTimeoutPeriod = config.connectTimeout.inMilliseconds
      ..onDisconnected = _onDisconnected;
    client.logging(on: false);
    client.onConnected = () => _logger.info('Evento MQTT: conectado');
    client.onSubscribed = (topic) => _logger.info('Assinatura confirmada: $topic');
    client.pongCallback = () => _logger.info('PONG recebido do broker');
    _client = client;

    try {
      await client.connect(config.username, config.password);
    } on Exception catch (e, s) {
      _logger.error('Falha ao conectar no broker', e, s);
      await disconnect();
      return Failure('Erro de conexão: $e', e);
    }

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

  void _onDisconnected() {
    _logger.warn('Evento MQTT: desconectado${_disconnectRequested ? '' : ' (inesperado)'}');
    _setStatus(ConnectionStatus.disconnected);
  }

  @override
  Future<void> disconnect() async {
    _disconnectRequested = true;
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
    _setStatus(ConnectionStatus.disconnected);
  }

  @override
  Future<void> dispose() async {
    await disconnect();
    await _statusController.close();
    await _messageController.close();
  }
}
