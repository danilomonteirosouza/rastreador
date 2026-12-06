import 'dart:async';
import 'dart:io';
import 'dart:math';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/core/time/clock.dart';
import 'package:app/app/data/datasources/remote/mqtt_client_factory.dart';
import 'package:app/app/domain/entities/broker_config.dart';
import 'package:app/app/domain/entities/connection_status.dart';
import 'package:app/app/domain/entities/device_ack.dart';
import 'package:app/app/domain/entities/telemetry_message.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';
import 'package:app/app/domain/services/position_parser.dart';
import 'package:mqtt_client/mqtt_client.dart';
import 'package:mqtt_client/mqtt_server_client.dart';

/// MQTT (TLS) implementation of [TelemetryRepository] using `mqtt_client`.
class MqttTelemetryRepository implements TelemetryRepository {
  MqttTelemetryRepository({
    required PositionParser parser,
    required Logger logger,
    Clock clock = const SystemClock(),
    MqttClientFactory clientFactory = defaultMqttClientFactory,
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
  final StreamController<DeviceAck> _ackController = StreamController.broadcast();
  String _ackTopic = '';

  MqttServerClient? _client;
  StreamSubscription<List<MqttReceivedMessage<MqttMessage>>>? _updates;
  ConnectionStatus _status = ConnectionStatus.disconnected;

  /// Connection generation: every connect()/disconnect() bumps it. A connection
  /// that completes after being superseded is discarded and events from old
  /// clients are ignored (avoids the new session being kicked out).
  int _generation = 0;

  /// Client id suffix, fixed while the app runs: two phones with the same
  /// broker user no longer kick each other out.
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

  @override
  Stream<DeviceAck> get acks => _ackController.stream;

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
    _logger.info('Connecting to broker: $config (client id $clientId)');
    _setStatus(ConnectionStatus.connecting);

    final client = _clientFactory(config.host, clientId, config.port)
      ..secure = true
      ..securityContext = SecurityContext.defaultContext
      ..keepAlivePeriod = config.keepAliveSeconds
      ..connectTimeoutPeriod = config.connectTimeout.inMilliseconds
      ..onDisconnected = (() => _onDisconnected(generation));
    client.logging(on: false);
    client.onConnected = () => _logger.info('MQTT event: connected');
    client.onSubscribed = (topic) => _logger.info('Subscription confirmed: $topic');
    client.pongCallback = () => _logger.info('PONG from broker');
    _client = client;

    bool superseded() => generation != _generation;

    try {
      await client.connect(config.username, config.password);
    } on Exception catch (e, s) {
      if (superseded()) return _discard(client);
      _logger.error('Broker connection failed', e, s);
      await disconnect();
      return Failure('Erro de conexão: $e', e);
    }
    if (superseded()) return _discard(client);

    final state = client.connectionStatus?.state;
    if (state != MqttConnectionState.connected) {
      final code = client.connectionStatus?.returnCode;
      _logger.error('Connection refused. State: $state | code: $code');
      await disconnect();
      return Failure('Falha ao conectar. Estado: $state | Código: $code');
    }

    _logger.info('Connected; subscribing to ${config.topic}');
    client.subscribe(config.topic, MqttQos.atMostOnce);
    _ackTopic = '${config.topic}/ack';
    client.subscribe(_ackTopic, MqttQos.atMostOnce); // device ACKs (e.g. SMS sent by the device)
    _updates = client.updates?.listen(
      _onMessages,
      onError: (Object e) => _logger.error('MQTT message stream error', e),
      cancelOnError: false,
    );
    _setStatus(ConnectionStatus.connected);
    return const Success(null);
  }

  @override
  Future<Result<void>> publish(String topic, String payload, {bool retain = false}) async {
    final client = _client;
    if (client == null || _status != ConnectionStatus.connected) {
      return const Failure('Conecte-se ao servidor primeiro');
    }
    try {
      final builder = MqttClientPayloadBuilder()..addUTF8String(payload);
      client.publishMessage(topic, MqttQos.atLeastOnce, builder.payload!, retain: retain);
      _logger.info('Published on $topic (${payload.length} bytes${retain ? ', retained' : ''})');
      return const Success(null);
    } catch (e) {
      _logger.error('Publish failed on $topic', e);
      return Failure('Falha ao publicar: $e', e);
    }
  }

  /// Closes a client whose connection was superseded or cancelled.
  Result<void> _discard(MqttServerClient client) {
    _logger.warn('Previous connection discarded (superseded or cancelled)');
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
      if (received.topic == _ackTopic) {
        final ack = DeviceAck.tryParse(raw);
        if (ack != null && !_ackController.isClosed) _ackController.add(ack);
        continue;
      }
      final position = _parser.parse(raw);
      _logger.info('Message on ${received.topic}: $raw');
      if (position == null) _logger.warn('Unrecognized position format');
      if (!_messageController.isClosed) {
        _messageController
            .add(TelemetryMessage(topic: received.topic, raw: raw, receivedAt: _clock.now(), position: position));
      }
    }
  }

  void _onDisconnected(int generation) {
    if (generation != _generation) return; // old client: ignore
    _logger.warn('MQTT event: disconnected by the broker or the network');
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
        _logger.error('Error while disconnecting', e);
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
