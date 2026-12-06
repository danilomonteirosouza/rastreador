import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/broker_config.dart';
import 'package:app/app/domain/entities/connection_status.dart';
import 'package:app/app/domain/entities/device_message.dart';

/// Creates an extra, independent broker connection (used to check and prepare
/// a new server before switching to it).
typedef TelemetryRepositoryFactory = TelemetryRepository Function();

/// Telemetry source contract (currently MQTT): every board talks on
/// `<root>/<device id>/<channel>`.
abstract interface class TelemetryRepository {
  /// Connection state changes.
  Stream<ConnectionStatus> get status;

  /// Messages of every board (info, status, positions, acks, network reports, ports).
  Stream<DeviceMessage> get deviceMessages;

  /// Records of the shared register kept on the broker (`<root>/_registro/...`).
  Stream<RegistryRecord> get registryRecords;

  /// Receives only these boards (an employee's team) instead of every board;
  /// `null` = every board. Applied now and on every new connection.
  Future<void> followDevices(Set<String>? deviceIds);

  ConnectionStatus get currentStatus;

  /// Connects and subscribes to the channels of every board under the root of [config].
  Future<Result<void>> connect(BrokerConfig config);

  Future<void> disconnect();

  /// Publishes [payload] on [topic] (requires a connection). [retain] keeps it
  /// on the broker for clients that subscribe later (e.g. the device config).
  Future<Result<void>> publish(String topic, String payload, {bool retain = false});

  Future<void> dispose();
}
