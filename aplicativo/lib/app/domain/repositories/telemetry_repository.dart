import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/broker_config.dart';
import 'package:app/app/domain/entities/connection_status.dart';
import 'package:app/app/domain/entities/device_ack.dart';
import 'package:app/app/domain/entities/telemetry_message.dart';

/// Telemetry source contract (currently MQTT).
abstract interface class TelemetryRepository {
  /// Connection state changes.
  Stream<ConnectionStatus> get status;

  /// Messages received on the subscribed topic.
  Stream<TelemetryMessage> get messages;

  /// Device acknowledgments received on `<topic>/ack` (e.g. SMS sent by the device).
  Stream<DeviceAck> get acks;

  ConnectionStatus get currentStatus;

  /// Connects and subscribes to the topic of [config].
  Future<Result<void>> connect(BrokerConfig config);

  Future<void> disconnect();

  /// Publishes [payload] on [topic] (requires a connection). [retain] keeps it
  /// on the broker for clients that subscribe later (e.g. the device config).
  Future<Result<void>> publish(String topic, String payload, {bool retain = false});

  Future<void> dispose();
}
