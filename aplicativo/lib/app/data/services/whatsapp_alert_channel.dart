import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/repositories/alert_channel.dart';
import 'package:url_launcher/url_launcher.dart';

/// Opens an external URL (injectable for tests).
typedef UrlOpener = Future<bool> Function(Uri uri);

Future<bool> _openExternal(Uri uri) => launchUrl(uri, mode: LaunchMode.externalApplication);

/// WhatsApp channel: opens the app with the message ready (`wa.me`).
/// The user confirms the final send in WhatsApp.
class WhatsAppAlertChannel implements AlertChannel {
  const WhatsAppAlertChannel({UrlOpener opener = _openExternal}) : _opener = opener;

  final UrlOpener _opener;

  /// Keeps digits only (country code + area code + number).
  static String sanitizePhone(String phone) => phone.replaceAll(RegExp(r'[^0-9]'), '');

  static Uri buildUri(String phone, String message) =>
      Uri.parse('https://wa.me/${sanitizePhone(phone)}?text=${Uri.encodeComponent(message)}');

  @override
  Future<Result<void>> send({required String recipient, required String message}) async {
    final phone = sanitizePhone(recipient);
    if (phone.isEmpty) return const Failure('Defina o telefone de notificação para enviar alertas');
    try {
      final opened = await _opener(buildUri(phone, message));
      return opened ? const Success(null) : const Failure('Não foi possível abrir o WhatsApp');
    } catch (e) {
      return Failure('Erro ao abrir WhatsApp: $e', e);
    }
  }
}
