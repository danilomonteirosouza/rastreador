import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/domain/repositories/alert_channel.dart';
import 'package:app/app/domain/usecases/alerts/alert_message_formatter.dart';

/// Notifies the owner about a tracker event through the alert channel.
class NotifyTrackerEvent {
  const NotifyTrackerEvent({
    required AlertChannel channel,
    required Logger logger,
    AlertMessageFormatter formatter = const AlertMessageFormatter(),
  })  : _channel = channel,
        _logger = logger,
        _formatter = formatter;

  final AlertChannel _channel;
  final Logger _logger;
  final AlertMessageFormatter _formatter;

  /// Returns [Success] also when the event raises no alert.
  Future<Result<void>> call(TrackerEvent event, {required String recipient}) async {
    final message = _formatter.format(event);
    if (message == null) {
      _logger.info('Event without alert: ${event.runtimeType}');
      return const Success(null);
    }
    if (recipient.trim().isEmpty) {
      _logger.warn('Alert phone not configured');
      return const Failure('Defina o telefone de notificação para enviar alertas');
    }
    _logger.info('Sending alert (${event.runtimeType})');
    return _channel.send(recipient: recipient, message: message);
  }
}
