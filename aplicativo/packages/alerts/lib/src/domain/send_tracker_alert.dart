import 'package:bovitrace_core/bovitrace_core.dart';

import 'alert_channel.dart';
import 'alert_message_formatter.dart';

/// Caso de uso: avisar o responsável sobre um evento do rastreador.
class SendTrackerAlert {
  const SendTrackerAlert({
    required AlertChannel channel,
    required Logger logger,
    AlertMessageFormatter formatter = const AlertMessageFormatter(),
  })  : _channel = channel,
        _logger = logger,
        _formatter = formatter;

  final AlertChannel _channel;
  final Logger _logger;
  final AlertMessageFormatter _formatter;

  /// Envia o alerta de [event] para [recipient].
  ///
  /// Devolve [Success] também quando o evento não gera alerta.
  Future<Result<void>> call(TrackerEvent event, {required String recipient}) async {
    final message = _formatter.format(event);
    if (message == null) {
      _logger.info('Evento sem alerta: ${event.runtimeType}');
      return const Success(null);
    }
    if (recipient.trim().isEmpty) {
      _logger.warn('Telefone de notificação não configurado');
      return const Failure('Defina o telefone de notificação para enviar alertas');
    }
    _logger.info('Enviando alerta (${event.runtimeType})');
    return _channel.send(recipient: recipient, message: message);
  }
}
