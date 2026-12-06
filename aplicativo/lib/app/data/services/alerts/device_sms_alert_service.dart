import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/alert_recipient.dart';
import 'package:app/app/domain/repositories/alert_service.dart';

/// Asks a board to send a test SMS now (returns why it could not, if so).
typedef DeviceTestSms = Future<Result<void>> Function();

/// SMS sent by the trackers through their own SIM.
///
/// The app hands every board its animal name, area and the recipient (see
/// `DeviceConfigSync`); each board checks its own GPS positions and sends the
/// SMS by itself, even with the app closed. [send] is only used by "Enviar
/// teste": it asks a connected board for a test SMS.
class DeviceSmsAlertService implements AlertService, AlertsSentByDevice {
  DeviceSmsAlertService({required DeviceTestSms requestTest}) : _requestTest = requestTest;

  static const serviceId = 'device_sms';

  final DeviceTestSms _requestTest;

  @override
  String get id => serviceId;
  @override
  String get displayName => 'SMS pelo rastreador (chip da placa)';
  @override
  String get description => 'Cada placa envia o SMS sozinha ao sair da área, mesmo com o app fechado';
  @override
  String get setupHint => 'Informe o número com DDI e DDD. O app passa o número, o nome e a área para cada placa; '
      'a placa precisa de sinal de celular (4G) para enviar.';
  @override
  Set<AlertField> get requiredFields => const {AlertField.phone};
  @override
  bool get isAutomatic => true;
  @override
  bool get isAvailable => true;

  @override
  Future<Result<void>> send({required AlertRecipient recipient, required String message}) async {
    final result = await _requestTest();
    return switch (result) {
      Success() => const Success(null),
      Failure(:final message) => Failure('Não foi possível pedir o SMS à placa: $message'),
    };
  }
}
