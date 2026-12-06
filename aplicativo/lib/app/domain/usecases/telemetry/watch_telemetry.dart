import 'package:app/app/domain/entities/connection_status.dart';
import 'package:app/app/domain/entities/device_message.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';

/// Exposes the connection state and the messages of every board.
class WatchTelemetry {
  const WatchTelemetry(this._repository);

  final TelemetryRepository _repository;

  Stream<ConnectionStatus> get status => _repository.status;
  Stream<DeviceMessage> get deviceMessages => _repository.deviceMessages;
  ConnectionStatus get currentStatus => _repository.currentStatus;
}
