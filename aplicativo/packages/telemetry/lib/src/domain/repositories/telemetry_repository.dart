import 'package:bovitrace_core/bovitrace_core.dart';

import '../entities/broker_config.dart';
import '../entities/connection_status.dart';
import '../entities/telemetry_message.dart';

/// Porta de saída para a fonte de telemetria (hoje, MQTT).
///
/// O domínio e a apresentação dependem só deste contrato; trocar o MQTT por
/// outro transporte exige apenas uma nova implementação.
abstract interface class TelemetryRepository {
  /// Mudanças de estado da conexão.
  Stream<ConnectionStatus> get status;

  /// Mensagens recebidas no tópico assinado.
  Stream<TelemetryMessage> get messages;

  ConnectionStatus get currentStatus;

  /// Conecta e assina o tópico de [config]. Desconecta antes, se preciso.
  Future<Result<void>> connect(BrokerConfig config);

  Future<void> disconnect();

  /// Libera recursos (fecha os streams).
  Future<void> dispose();
}
