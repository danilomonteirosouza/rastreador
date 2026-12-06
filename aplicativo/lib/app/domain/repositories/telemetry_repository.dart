import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/broker_config.dart';
import 'package:app/app/domain/entities/connection_status.dart';
import 'package:app/app/domain/entities/telemetry_message.dart';

/// Telemetry source contract (currently MQTT).
abstract interface class TelemetryRepository {
  /// Connection state changes.
  Stream<ConnectionStatus> get status;

  /// Messages received on the subscribed topic.
  Stream<TelemetryMessage> get messages;

  ConnectionStatus get currentStatus;

  /// Connects and subscribes to the topic of [config].
  Future<Result<void>> connect(BrokerConfig config);

  Future<void> disconnect();

  Future<void> dispose();
}
