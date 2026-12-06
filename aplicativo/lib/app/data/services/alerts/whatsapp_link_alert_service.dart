import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/utils/phone_number.dart';
import 'package:app/app/data/services/alerts/url_opener.dart';
import 'package:app/app/domain/entities/alert_recipient.dart';
import 'package:app/app/domain/repositories/alert_service.dart';

/// WhatsApp opening the chat with the message ready (`wa.me`); the user taps Send.
class WhatsAppLinkAlertService implements AlertService {
  const WhatsAppLinkAlertService({UrlOpener opener = openExternalUrl}) : _opener = opener;

  static const serviceId = 'whatsapp_link';

  final UrlOpener _opener;

  @override
  String get id => serviceId;
  @override
  String get displayName => 'WhatsApp (abrir conversa)';
  @override
  String get description => 'Abre o WhatsApp com a mensagem pronta; você toca em Enviar';
  @override
  String get setupHint => 'Informe o número com DDI e DDD, só dígitos.';
  @override
  Set<AlertField> get requiredFields => const {AlertField.phone};
  @override
  bool get isAutomatic => false;
  @override
  bool get isAvailable => true;

  static Uri buildUri(String phone, String message) =>
      Uri.parse('https://wa.me/${PhoneNumber.digits(phone)}?text=${Uri.encodeComponent(message)}');

  @override
  Future<Result<void>> send({required AlertRecipient recipient, required String message}) async {
    try {
      final opened = await _opener(buildUri(recipient.phone, message));
      return opened ? const Success(null) : const Failure('Não foi possível abrir o WhatsApp');
    } catch (e) {
      return Failure('Erro ao abrir o WhatsApp: $e', e);
    }
  }
}
