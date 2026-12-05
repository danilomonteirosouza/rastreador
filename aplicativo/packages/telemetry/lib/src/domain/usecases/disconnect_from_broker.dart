import '../repositories/telemetry_repository.dart';

/// Caso de uso: encerrar a conexão com o broker.
class DisconnectFromBroker {
  const DisconnectFromBroker(this._repository);

  final TelemetryRepository _repository;

  Future<void> call() => _repository.disconnect();
}
