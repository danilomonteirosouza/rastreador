import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/broker_config.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';

/// Connects to the broker and subscribes to the tracker topic.
class ConnectToBroker {
  const ConnectToBroker(this._repository);

  final TelemetryRepository _repository;

  Future<Result<void>> call(BrokerConfig config) async {
    if (!config.isComplete) {
      return const Failure('Preencha endereço, usuário e tópico antes de conectar');
    }
    return _repository.connect(config);
  }
}
