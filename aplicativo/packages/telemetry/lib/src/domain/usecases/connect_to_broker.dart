import 'package:bovitrace_core/bovitrace_core.dart';

import '../entities/broker_config.dart';
import '../repositories/telemetry_repository.dart';

/// Caso de uso: conectar ao broker e assinar o tópico do rastreador.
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
