import 'dart:async';
import 'dart:convert';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/utils/phone_number.dart';
import 'package:app/app/domain/entities/alert_recipient.dart';
import 'package:app/app/domain/repositories/alert_service.dart';
import 'package:http/http.dart' as http;

/// Credentials of the official WhatsApp Cloud API (Meta), from `secrets.dart`.
class WhatsAppCloudConfig {
  const WhatsAppCloudConfig({
    required this.accessToken,
    required this.phoneNumberId,
    required this.templateName,
    this.languageCode = 'pt_BR',
    this.graphVersion = 'v23.0',
  });

  final String accessToken;
  final String phoneNumberId;

  /// Approved template with one body variable ({{1}}) that receives the alert text.
  final String templateName;
  final String languageCode;
  final String graphVersion;

  bool get isComplete => accessToken.trim().isNotEmpty && phoneNumberId.trim().isNotEmpty && templateName.trim().isNotEmpty;
}

/// Official WhatsApp Cloud API (Meta). Paid per message; business-initiated
/// messages must use an approved template.
///
/// Note: the access token ships inside the app. For production, move this
/// service to a server and keep the token there.
class WhatsAppCloudAlertService implements AlertService {
  WhatsAppCloudAlertService({required this.config, http.Client? client}) : _client = client ?? http.Client();

  static const serviceId = 'whatsapp_cloud';

  final WhatsAppCloudConfig config;
  final http.Client _client;

  @override
  String get id => serviceId;
  @override
  String get displayName => 'WhatsApp Cloud API (Meta)';
  @override
  String get description => 'Envio oficial e automático, cobrado por mensagem';
  @override
  String get setupHint => 'Requer conta Meta Business, número próprio e modelo de mensagem aprovado '
      '(configurados no secrets.dart). Informe o número com DDI e DDD.';
  @override
  Set<AlertField> get requiredFields => const {AlertField.phone};
  @override
  bool get isAutomatic => true;
  @override
  bool get isAvailable => config.isComplete;

  /// Template variables cannot contain line breaks, tabs or long runs of spaces.
  static String flatten(String text) =>
      text.split('\n').map((l) => l.trim()).where((l) => l.isNotEmpty).join(' · ').replaceAll(RegExp(r'\s{2,}'), ' ');

  Map<String, dynamic> buildBody(AlertRecipient recipient, String message) => {
        'messaging_product': 'whatsapp',
        'to': PhoneNumber.digits(recipient.phone),
        'type': 'template',
        'template': {
          'name': config.templateName,
          'language': {'code': config.languageCode},
          'components': [
            {
              'type': 'body',
              'parameters': [
                {'type': 'text', 'text': flatten(message)},
              ],
            },
          ],
        },
      };

  @override
  Future<Result<void>> send({required AlertRecipient recipient, required String message}) async {
    try {
      final response = await _client
          .post(
            Uri.https('graph.facebook.com', '/${config.graphVersion}/${config.phoneNumberId}/messages'),
            headers: {'Authorization': 'Bearer ${config.accessToken}', 'Content-Type': 'application/json'},
            body: jsonEncode(buildBody(recipient, message)),
          )
          .timeout(const Duration(seconds: 20));
      if (response.statusCode >= 200 && response.statusCode < 300) return const Success(null);
      final error = (jsonDecode(response.body) as Map<String, dynamic>)['error'] as Map<String, dynamic>?;
      return Failure('WhatsApp Cloud API recusou o envio: ${error?['message'] ?? response.statusCode}');
    } on TimeoutException {
      return const Failure('WhatsApp Cloud API não respondeu a tempo');
    } catch (e) {
      return Failure('Falha ao enviar pela WhatsApp Cloud API: $e', e);
    }
  }
}
