import 'package:bovitrace_core/bovitrace_core.dart';

/// Canal de entrega de alertas (WhatsApp, SMS, e-mail, push...).
///
/// Novos canais implementam esta interface; o caso de uso não muda.
abstract interface class AlertChannel {
  /// Envia [message] para [recipient] (formato definido pelo canal).
  Future<Result<void>> send({required String recipient, required String message});
}
