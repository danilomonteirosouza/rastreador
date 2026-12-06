import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/domain/entities/alert_recipient.dart';
import 'package:app/app/domain/services/alert_service_registry.dart';
import 'package:app/app/domain/usecases/alerts/notify_tracker_event.dart';

/// Sends a test message through the selected service (settings screen).
class SendTestAlert {
  const SendTestAlert({required AlertServiceRegistry registry, required Logger logger})
      : _registry = registry,
        _logger = logger;

  final AlertServiceRegistry _registry;
  final Logger _logger;

  static const message = 'Teste do BoviTrace: os alertas de saída da área e de falta de sinal chegarão por aqui.';

  Future<Result<void>> call({required String serviceId, required AlertRecipient recipient}) => deliverAlert(
      registry: _registry, logger: _logger, serviceId: serviceId, recipient: recipient, message: message);
}
