import 'package:app/app/domain/repositories/telemetry_repository.dart';

/// Closes the broker connection.
class DisconnectFromBroker {
  const DisconnectFromBroker(this._repository);

  final TelemetryRepository _repository;

  Future<void> call() => _repository.disconnect();
}
