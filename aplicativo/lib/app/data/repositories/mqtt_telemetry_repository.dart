import 'dart:async';
import 'dart:io';
import 'dart:math';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/core/time/clock.dart';
import 'package:app/app/data/datasources/remote/mqtt_client_factory.dart';
import 'package:app/app/domain/entities/broker_config.dart';
import 'package:app/app/domain/entities/connection_status.dart';
import 'dart:convert';

import 'package:app/app/domain/entities/device_ack.dart';
import 'package:app/app/domain/entities/device_message.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';
import 'package:app/app/domain/services/position_parser.dart';
import 'package:mqtt_client/mqtt_client.dart';
import 'package:mqtt_client/mqtt_server_client.dart';

/// MQTT (TLS by default) implementation of [TelemetryRepository] using `mqtt_client`.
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
  final StreamController<DeviceMessage> _deviceController = StreamController.broadcast();
  final StreamController<RegistryRecord> _registryController = StreamController.broadcast();

  /// Boards followed (`null` = every board, with a wildcard subscription).
  Set<String>? _followed;

  /// Root of the device topics of the current connection (`<root>/<id>/<channel>`).
  String _root = '';

  /// Channels every board publishes on.
  static const channels = ['info', 'status', 'pos', 'ack', 'net', 'ports'];

  /// Folder of the shared register on the broker.
  static const registryFolder = '_registro';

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
  Stream<DeviceMessage> get deviceMessages => _deviceController.stream;

  @override
  Stream<RegistryRecord> get registryRecords => _registryController.stream;

  void _subscribeDevices(MqttServerClient client) {
    final followed = _followed;
    for (final channel in channels) {
      if (followed == null) {
        client.subscribe('$_root/+/$channel', MqttQos.atLeastOnce);
      } else {
        for (final id in followed) {
          client.subscribe('$_root/$id/$channel', MqttQos.atLeastOnce);
        }
      }
    }
  }

  void _unsubscribeDevices(MqttServerClient client) {
    final followed = _followed;
    for (final channel in channels) {
      if (followed == null) {
        client.unsubscribe('$_root/+/$channel');
      } else {
        for (final id in followed) {
          client.unsubscribe('$_root/$id/$channel');
        }
      }
    }
  }

  @override
  Future<void> followDevices(Set<String>? deviceIds) async {
    final client = _client;
    if (client != null && _status == ConnectionStatus.connected) _unsubscribeDevices(client);
    _followed = deviceIds == null ? null : Set.of(deviceIds);
    if (client != null && _status == ConnectionStatus.connected) _subscribeDevices(client);
    _logger.info('Following ${deviceIds == null ? 'every board' : '${deviceIds.length} board(s)'}');
  }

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
    _logger.info('Connecting to broker: $config (client id $clientId)');
    _setStatus(ConnectionStatus.connecting);

    final client = _clientFactory(config.host, clientId, config.port)
      ..secure = config.tls
      ..securityContext = _securityContext(config)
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
      // Hard limit: an address that does not resolve can hang the client far
      // beyond its own connect timeout.
      await client.connect(config.username, config.password).timeout(config.connectTimeout + const Duration(seconds: 10));
    } on TimeoutException catch (e) {
      if (superseded()) return _discard(client);
      _logger.error('Broker connection timed out', e);
      await disconnect();
      return Failure('O servidor não respondeu: confira o endereço e a porta', e);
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

    _root = config.topic;
    _logger.info('Connected; subscribing to the boards and to $_root/$registryFolder/#');
    _subscribeDevices(client);
    client.subscribe('$_root/$registryFolder/#', MqttQos.atLeastOnce);
    _updates = client.updates?.listen(
      _onMessages,
      onError: (Object e) => _logger.error('MQTT message stream error', e),
      cancelOnError: false,
    );
    _setStatus(ConnectionStatus.connected);
    return const Success(null);
  }

  /// The phone's trusted authorities, plus the broker's own certificate when given.
  static SecurityContext _securityContext(BrokerConfig config) {
    if (config.caPem.trim().isEmpty) return SecurityContext.defaultContext;
    return SecurityContext(withTrustedRoots: true)..setTrustedCertificatesBytes(utf8.encode(config.caPem));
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
      final regPrefix = '$_root/$registryFolder/';
      if (received.topic.startsWith(regPrefix)) {
        final rest = received.topic.substring(regPrefix.length).split('/');
        if (rest.length == 2 && !_registryController.isClosed) {
          _registryController.add(RegistryRecord(rest[0], rest[1], raw));
        }
        continue;
      }
      final parsed = parseDeviceMessage(_root, received.topic, raw, _clock.now(), _parser);
      if (parsed == null) continue;
      if (parsed is! DevicePositionReceived) _logger.info('${received.topic}: $raw');
      if (!_deviceController.isClosed) _deviceController.add(parsed);
    }
  }

  /// `<root>/<id>/<channel>` + payload → [DeviceMessage] (`null` when not a device message).
  static DeviceMessage? parseDeviceMessage(String root, String topic, String raw, DateTime at, PositionParser parser) {
    final parts = topic.split('/');
    if (parts.length != 3 || parts[0] != root || parts[1].isEmpty) return null;
    final id = parts[1];
    if (raw.trim().isEmpty) return null; // retained message cleared
    Map<String, dynamic>? json() {
      try {
        final v = jsonDecode(raw);
        return v is Map<String, dynamic> ? v : null;
      } on FormatException {
        return null;
      }
    }

    switch (parts[2]) {
      case 'info':
        final j = json();
        if (j == null) return null;
        return DeviceInfoReceived(id, at, DeviceInfo(id: id, model: '${j['model'] ?? ''}', firmware: '${j['fw'] ?? ''}'));
      case 'status':
        final j = json();
        if (j == null || j['online'] is! bool) return null;
        return DeviceStatusReceived(id, at, online: j['online'] as bool, network: '${j['net'] ?? ''}');
      case 'pos':
        final p = parser.parse(raw);
        return p == null ? null : DevicePositionReceived(id, at, p);
      case 'ack':
        final ack = DeviceAck.tryParse(raw);
        return ack == null ? null : DeviceAckReceived(id, at, ack);
      case 'net':
        return DeviceNetworkReport(id, at, raw);
      case 'ports':
        final j = json();
        return j == null ? null : DevicePortsReceived(id, at, parsePorts(j));
    }
    return null;
  }

  static PortMap parsePorts(Map<String, dynamic> j) {
    final free = [for (final p in (j['free'] as List? ?? const [])) if (p is num) p.toInt()];
    final used = <OutputState>[];
    for (final u in (j['used'] as List? ?? const [])) {
      if (u is! Map) continue;
      final name = u['name'], pin = u['pin'];
      if (name is! String || pin is! num) continue;
      used.add(OutputState(
        spec: OutputSpec(
          name: name,
          pin: pin.toInt(),
          activeLow: u['low'] == true,
          onCommand: u['on_cmd'] as String?,
          offCommand: u['off_cmd'] as String?,
          pulseSeconds: (u['pulse_s'] as num?)?.toInt() ?? 0,
        ),
        on: u['on'] == true,
      ));
    }
    final reserved = <int, String>{
      for (final r in (j['reserved'] as List? ?? const []))
        if (r is Map && r['pin'] is num) (r['pin'] as num).toInt(): '${r['use'] ?? ''}',
    };
    return PortMap(free: free, used: used, reserved: reserved);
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
    await _deviceController.close();
    await _registryController.close();
  }
}
