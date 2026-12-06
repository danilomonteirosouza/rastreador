import 'package:app/app/core/errors/result.dart';

/// Alert delivery channel (WhatsApp, SMS, e-mail, push…).
abstract interface class AlertChannel {
  /// Sends [message] to [recipient] (format defined by the channel).
  Future<Result<void>> send({required String recipient, required String message});
}
