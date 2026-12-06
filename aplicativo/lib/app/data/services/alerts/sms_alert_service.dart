import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/utils/phone_number.dart';
import 'package:app/app/data/datasources/device/sms_gateway.dart';
import 'package:app/app/data/services/alerts/url_opener.dart';
import 'package:app/app/domain/entities/alert_recipient.dart';
import 'package:app/app/domain/repositories/alert_service.dart';

/// SMS through the phone's own SIM. Sent automatically on Android (permission
/// asked once); without permission, or on iPhone, the SMS app opens with the
/// message ready.
class SmsAlertService implements AlertService {
  const SmsAlertService({SmsGateway gateway = const PlatformSmsGateway(), UrlOpener opener = openExternalUrl})
      : _gateway = gateway,
        _opener = opener;

  static const serviceId = 'sms';

  final SmsGateway _gateway;
  final UrlOpener _opener;

  @override
  String get id => serviceId;
  @override
  String get displayName => 'SMS (chip do celular)';
  @override
  String get description => 'Envia sozinho pelo chip do celular; custo conforme o seu plano';
  @override
  String get setupHint => 'Informe o número com DDI e DDD. Na primeira vez, o Android pede permissão para enviar SMS.';
  @override
  Set<AlertField> get requiredFields => const {AlertField.phone};
  @override
  bool get isAutomatic => true;
  @override
  bool get isAvailable => true;

  static Uri buildUri(String phone, String message) =>
      Uri(scheme: 'sms', path: PhoneNumber.international(phone), queryParameters: {'body': message});

  @override
  Future<Result<void>> send({required AlertRecipient recipient, required String message}) async {
    final phone = PhoneNumber.international(recipient.phone);
    final status = await _gateway.send(phone: phone, message: message);
    switch (status) {
      case SmsSendStatus.sent:
        return const Success(null);
      case SmsSendStatus.failed:
        return const Failure('O SMS não foi enviado: verifique o chip e o saldo do celular');
      case SmsSendStatus.permissionDenied:
      case SmsSendStatus.unavailable:
        try {
          final opened = await _opener(buildUri(phone, message));
          if (!opened) return const Failure('Não foi possível abrir o app de SMS');
          return status == SmsSendStatus.permissionDenied
              ? const Failure('Sem permissão de SMS: a mensagem foi aberta no app de SMS para você enviar')
              : const Success(null);
        } catch (e) {
          return Failure('Erro ao abrir o app de SMS: $e', e);
        }
    }
  }
}
