import 'dart:convert';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/core/utils/sms_text.dart';
import 'package:app/app/data/services/alerts/device_sms_alert_service.dart';
import 'package:app/app/data/services/alerts/whatsapp_link_alert_service.dart';
import 'package:app/app/domain/entities/alert_recipient.dart';
import 'package:app/app/domain/entities/device_config.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/geofence.dart';
import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/domain/services/alert_service_registry.dart';
import 'package:app/app/domain/usecases/alerts/alert_message_formatter.dart';
import 'package:app/app/domain/usecases/alerts/notify_tracker_event.dart';
import 'package:app/app/domain/usecases/alerts/publish_device_config.dart';
import 'package:flutter_test/flutter_test.dart';

import '../../presentation/services/telemetry_session_test.dart' show FakeTelemetryRepository;

void main() {
  const left = LeftGeofence(
    trackerId: 'rastreador',
    position: GeoPoint(-7.5897900, -35.0514400),
    center: GeoPoint(-7.5805793, -35.0514412),
    distanceMeters: 1013.2,
    radiusMeters: 500,
  );

  test('SMS text is plain ASCII, one line and fits one SMS', () {
    final text = SmsText.compact(const AlertMessageFormatter().format(left)!);
    expect(text, startsWith('ALERTA: rastreador saiu da area de atuacao. | Pos: -7.5897900, -35.0514400'));
    expect(text, contains('Dist: 1013.2 m'));
    expect(text, contains('Raio: 500.0 m'));
    expect(text.length, lessThanOrEqualTo(SmsText.maxLength));
    expect(RegExp(r'^[\x20-\x7E]*$').hasMatch(text), isTrue);
    expect(SmsText.compact('x' * 300).length, SmsText.maxLength);
  });

  test('device config JSON carries the recipient and the geofence', () {
    const config = DeviceConfig(
      smsTo: '5581999999999',
      fence: Geofence(center: GeoPoint(-7.58, -35.05), radiusMeters: 500),
    );
    expect(jsonDecode(config.toJson()), {
      'sms_to': '5581999999999',
      'fence': {'lat': -7.58, 'lng': -35.05, 'radius_m': 500},
    });
    expect(jsonDecode(const DeviceConfig().toJson()), {'sms_to': '', 'fence': null});
  });

  test('PublishDeviceConfig publishes retained on <topic>/config', () async {
    final repo = FakeTelemetryRepository();
    await PublishDeviceConfig(repo)('rastreador', const DeviceConfig(smsTo: '5581'));
    expect(repo.published.single.$1, 'rastreador/config');
    expect(repo.published.single.$3, isTrue);
  });

  test('"Enviar teste" asks the device for an SMS on <topic>/sms', () async {
    final repo = FakeTelemetryRepository();
    final service = DeviceSmsAlertService(repository: repo, baseTopic: () => 'rastreador');
    expect(await service.send(recipient: const AlertRecipient(phone: '5581'), message: 'Olá, área'), isA<Success<void>>());
    expect(repo.published.single.$1, 'rastreador/sms');
    expect(jsonDecode(repo.published.single.$2), {'text': 'Ola, area'});
    expect(repo.published.single.$3, isFalse);

    repo.publishResult = const Failure('Conecte-se ao servidor primeiro');
    expect(await service.send(recipient: const AlertRecipient(phone: '5581'), message: 'x'), isA<Failure<void>>());
  });

  test('alerts are not sent by the app when the device sends them', () async {
    final repo = FakeTelemetryRepository();
    final registry = AlertServiceRegistry(
      services: [const WhatsAppLinkAlertService(), DeviceSmsAlertService(repository: repo, baseTopic: () => 't')],
      defaultId: WhatsAppLinkAlertService.serviceId,
    );
    final notify = NotifyTrackerEvent(registry: registry, logger: const SilentLogger());
    final result = await notify(left, serviceId: DeviceSmsAlertService.serviceId, recipient: const AlertRecipient(phone: '5581'));
    expect(result, isA<Success<void>>());
    expect(repo.published, isEmpty);
  });
}
