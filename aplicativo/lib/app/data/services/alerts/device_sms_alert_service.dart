import 'dart:convert';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/utils/sms_text.dart';
import 'package:app/app/domain/entities/alert_recipient.dart';
import 'package:app/app/domain/repositories/alert_service.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';

/// SMS sent by the tracker through its own SIM.
///
/// The app hands the recipient and the geofence to the device (see
/// `DeviceConfigSync`); the device checks every GPS position and sends the SMS
/// by itself, even with the app closed. [send] is only used by "Enviar teste":
/// it asks the device, on `<topic>/sms`, to send a test SMS now.
class DeviceSmsAlertService implements AlertService, AlertsSentByDevice {
  DeviceSmsAlertService({required TelemetryRepository repository, required String Function() baseTopic})
      : _repository = repository,
        _baseTopic = baseTopic;

  static const serviceId = 'device_sms';

  final TelemetryRepository _repository;
  final String Function() _baseTopic;

  @override
  String get id => serviceId;
  @override
  String get displayName => 'SMS pelo rastreador (chip da placa)';
  @override
  String get description => 'A placa envia o SMS sozinha ao sair da área, mesmo com o app fechado';
  @override
  String get setupHint => 'Informe o número com DDI e DDD. O app passa o número e a área para a placa '
      'quando estiver conectado; a placa precisa de sinal de celular (4G) para enviar.';
  @override
  Set<AlertField> get requiredFields => const {AlertField.phone};
  @override
  bool get isAutomatic => true;
  @override
  bool get isAvailable => true;

  static String topicFor(String baseTopic) => '$baseTopic/sms';

  @override
  Future<Result<void>> send({required AlertRecipient recipient, required String message}) async {
    final result = await _repository.publish(topicFor(_baseTopic()), jsonEncode({'text': SmsText.compact(message)}));
    return switch (result) {
      Success() => const Success(null),
      Failure(:final message) => Failure('Não foi possível pedir o SMS à placa: $message'),
    };
  }
}
