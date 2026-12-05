import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:url_launcher/url_launcher.dart';

import '../domain/alert_channel.dart';

/// Abre uma URL externa (injetável para testes).
typedef UrlOpener = Future<bool> Function(Uri uri);

Future<bool> _openExternal(Uri uri) => launchUrl(uri, mode: LaunchMode.externalApplication);

/// Canal WhatsApp: abre o aplicativo com a mensagem pronta (`wa.me`).
///
/// O envio final é feito pelo usuário no WhatsApp; o aplicativo não envia
/// mensagens sozinho.
class WhatsAppAlertChannel implements AlertChannel {
  const WhatsAppAlertChannel({UrlOpener opener = _openExternal}) : _opener = opener;

  final UrlOpener _opener;

  /// Mantém só os dígitos (DDI + DDD + número).
  static String sanitizePhone(String phone) => phone.replaceAll(RegExp(r'[^0-9]'), '');

  static Uri buildUri(String phone, String message) =>
      Uri.parse('https://wa.me/${sanitizePhone(phone)}?text=${Uri.encodeComponent(message)}');

  @override
  Future<Result<void>> send({required String recipient, required String message}) async {
    final phone = sanitizePhone(recipient);
    if (phone.isEmpty) {
      return const Failure('Defina o telefone de notificação para enviar alertas');
    }
    try {
      final opened = await _opener(buildUri(phone, message));
      return opened ? const Success(null) : const Failure('Não foi possível abrir o WhatsApp');
    } catch (e) {
      return Failure('Erro ao abrir WhatsApp: $e', e);
    }
  }
}
