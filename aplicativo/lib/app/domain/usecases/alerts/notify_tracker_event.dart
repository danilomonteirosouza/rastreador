import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/domain/entities/alert_recipient.dart';
import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/domain/repositories/alert_service.dart';
import 'package:app/app/domain/services/alert_service_registry.dart';
import 'package:app/app/domain/usecases/alerts/alert_message_formatter.dart';

/// User-facing message for a missing recipient field (Portuguese).
String missingFieldMessage(AlertField field) => switch (field) {
      AlertField.phone => 'Defina o telefone de notificação para enviar alertas',
      AlertField.apiKey => 'Defina a chave do serviço de alertas',
      AlertField.chatId => 'Defina o ID do chat que recebe os alertas',
    };

/// Sends [message] through the selected service after checking its fields.
Future<Result<void>> deliverAlert({
  required AlertServiceRegistry registry,
  required Logger logger,
  required String serviceId,
  required AlertRecipient recipient,
  required String message,
}) async {
  final AlertService service = registry.resolve(serviceId);
  for (final field in service.requiredFields) {
    if (recipient.valueOf(field).trim().isEmpty) {
      logger.warn('Alert not sent: ${field.name} missing for ${service.id}');
      return Failure(missingFieldMessage(field));
    }
  }
  logger.info('Sending alert through ${service.id} to $recipient');
  final result = await service.send(recipient: recipient, message: message);
  if (result case Failure(:final message)) logger.warn('Alert failed (${service.id}): $message');
  return result;
}

/// Notifies the owner about a tracker event through the selected alert service.
class NotifyTrackerEvent {
  const NotifyTrackerEvent({
    required AlertServiceRegistry registry,
    required Logger logger,
    AlertMessageFormatter formatter = const AlertMessageFormatter(),
  })  : _registry = registry,
        _logger = logger,
        _formatter = formatter;

  final AlertServiceRegistry _registry;
  final Logger _logger;
  final AlertMessageFormatter _formatter;

  /// Returns [Success] also when the event raises no alert.
  Future<Result<void>> call(TrackerEvent event, {required String serviceId, required AlertRecipient recipient}) {
    final message = _formatter.format(event);
    if (message == null) {
      _logger.info('Event without alert: ${event.runtimeType}');
      return Future.value(const Success(null));
    }
    if (_registry.resolve(serviceId) is AlertsSentByDevice) {
      _logger.info('Alert ${event.runtimeType} is sent by the device itself');
      return Future.value(const Success(null));
    }
    return deliverAlert(
        registry: _registry, logger: _logger, serviceId: serviceId, recipient: recipient, message: message);
  }
}
