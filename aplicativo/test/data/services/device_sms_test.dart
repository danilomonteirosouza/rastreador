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

import '../../support/fakes.dart';

void main() {
  const left = LeftGeofence(
    trackerId: 'c82e183cf3c4',
    trackerName: 'Mimosa',
    areaName: 'Pasto 1',
    position: GeoPoint(-7.5897900, -35.0514400),
    center: GeoPoint(-7.5805793, -35.0514412),
    distanceMeters: 1013.2,
    radiusMeters: 500,
  );

  test('alert text names the animal and the area', () {
    final text = const AlertMessageFormatter().format(left)!;
    expect(text, startsWith('ALERTA: Mimosa saiu da área Pasto 1.'));
  });

  test('SMS text is plain ASCII, one line and fits one SMS', () {
    final text = SmsText.compact(const AlertMessageFormatter().format(left)!);
    expect(text, startsWith('ALERTA: Mimosa saiu da area Pasto 1. | Pos: -7.5897900, -35.0514400'));
    expect(text, contains('Dist: 1013.2 m'));
    expect(text.length, lessThanOrEqualTo(SmsText.maxLength));
    expect(RegExp(r'^[\x20-\x7E]*$').hasMatch(text), isTrue);
  });

  test('device config JSON carries name, area, recipient and the area geometry', () {
    const config = DeviceConfig(
      name: 'Mimosa',
      area: 'Pasto 1',
      smsTo: ['5581999999999', '5581988887777'],
      fence: Geofence(center: GeoPoint(-7.58, -35.05), radiusMeters: 800),
    );
    expect(jsonDecode(config.toJson()), {
      'name': 'Mimosa',
      'area': 'Pasto 1',
      'sms_to': ['5581999999999', '5581988887777'],
      'fence': {'lat': -7.58, 'lng': -35.05, 'radius_m': 800},
    });
  });

  test('recipients: team (or general) phone first, then supervision; no repeats; at most 4', () {
    expect(DeviceConfig.recipients(main: '5581911111111', supervision: ['5581922222222', '5581911111111']),
        ['5581911111111', '5581922222222']);
    expect(DeviceConfig.recipients(main: '', supervision: ['5581922222222']), ['5581922222222']);
    expect(DeviceConfig.recipients(main: '1', supervision: ['2', '3', '4', '5']), ['1', '2', '3', '4']);
  });

  test('PublishDeviceConfig publishes retained on <root>/<id>/config and can clear it', () async {
    final repo = FakeTelemetryRepository();
    await PublishDeviceConfig(repo)('rastreador', 'c82e', const DeviceConfig(name: 'A'));
    await PublishDeviceConfig(repo).clear('rastreador', 'c82e');
    expect(repo.published[0].$1, 'rastreador/c82e/config');
    expect(repo.published[0].$3, isTrue);
    expect(repo.published[1].$2, isEmpty);
  });

  test('"Enviar teste" asks a board for a test SMS', () async {
    var asked = 0;
    final service = DeviceSmsAlertService(requestTest: () async {
      asked++;
      return const Success(null);
    });
    expect(await service.send(recipient: const AlertRecipient(phone: '5581'), message: 'x'), isA<Success<void>>());
    expect(asked, 1);
    final failing = DeviceSmsAlertService(requestTest: () async => const Failure('nenhuma placa'));
    expect(await failing.send(recipient: const AlertRecipient(phone: '5581'), message: 'x'), isA<Failure<void>>());
  });

  test('alerts are not sent by the app when the boards send them', () async {
    var asked = 0;
    final registry = AlertServiceRegistry(
      services: [
        const WhatsAppLinkAlertService(),
        DeviceSmsAlertService(requestTest: () async {
          asked++;
          return const Success(null);
        }),
      ],
      defaultId: WhatsAppLinkAlertService.serviceId,
    );
    final notify = NotifyTrackerEvent(registry: registry, logger: const SilentLogger());
    final result = await notify(left, serviceId: DeviceSmsAlertService.serviceId, recipient: const AlertRecipient(phone: '5581'));
    expect(result, isA<Success<void>>());
    expect(asked, 0);
  });
}
