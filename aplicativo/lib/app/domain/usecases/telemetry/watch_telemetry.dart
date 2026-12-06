import 'package:app/app/domain/entities/connection_status.dart';
import 'package:app/app/domain/entities/telemetry_message.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';

/// Exposes the connection state and the incoming messages.
class WatchTelemetry {
  const WatchTelemetry(this._repository);

  final TelemetryRepository _repository;

  Stream<ConnectionStatus> get status => _repository.status;
  Stream<TelemetryMessage> get messages => _repository.messages;
  ConnectionStatus get currentStatus => _repository.currentStatus;
}
