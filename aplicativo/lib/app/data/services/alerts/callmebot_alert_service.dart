import 'dart:async';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/utils/phone_number.dart';
import 'package:app/app/domain/entities/alert_recipient.dart';
import 'package:app/app/domain/repositories/alert_service.dart';
import 'package:http/http.dart' as http;

/// Automatic WhatsApp through CallMeBot (free, personal use, not official).
/// Each recipient activates it once and receives a personal key.
class CallMeBotAlertService implements AlertService {
  CallMeBotAlertService({http.Client? client}) : _client = client ?? http.Client();

  static const serviceId = 'callmebot';

  final http.Client _client;

  @override
  String get id => serviceId;
  @override
  String get displayName => 'CallMeBot (WhatsApp automático)';
  @override
  String get description => 'Envia sozinho pelo WhatsApp, grátis (serviço não oficial)';
  @override
  String get setupHint => 'Ative uma vez: siga as instruções em callmebot.com (WhatsApp) e '
      'cole aqui a chave (apikey) que você receber.';
  @override
  Set<AlertField> get requiredFields => const {AlertField.phone, AlertField.apiKey};
  @override
  bool get isAutomatic => true;
  @override
  bool get isAvailable => true;

  static Uri buildUri(AlertRecipient recipient, String message) =>
      Uri.https('api.callmebot.com', '/whatsapp.php', {
        'phone': PhoneNumber.international(recipient.phone),
        'text': message,
        'apikey': recipient.apiKey.trim(),
      });

  @override
  Future<Result<void>> send({required AlertRecipient recipient, required String message}) async {
    try {
      final response = await _client.get(buildUri(recipient, message)).timeout(const Duration(seconds: 20));
      final body = response.body;
      if (response.statusCode == 200 && !body.contains('APIKey is invalid') && !body.contains('ERROR')) {
        return const Success(null);
      }
      if (body.contains('APIKey is invalid')) return const Failure('Chave do CallMeBot inválida');
      return Failure('CallMeBot recusou o envio (HTTP ${response.statusCode})');
    } on TimeoutException {
      return const Failure('CallMeBot não respondeu a tempo');
    } catch (e) {
      return Failure('Falha ao enviar pelo CallMeBot: $e', e);
    }
  }
}
