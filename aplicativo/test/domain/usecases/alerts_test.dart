import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/domain/entities/alert_recipient.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/domain/repositories/alert_service.dart';
import 'package:app/app/domain/services/alert_service_registry.dart';
import 'package:app/app/domain/usecases/alerts/alert_message_formatter.dart';
import 'package:app/app/domain/usecases/alerts/discover_alert_chat.dart';
import 'package:app/app/domain/usecases/alerts/notify_tracker_event.dart';
import 'package:app/app/domain/usecases/alerts/send_test_alert.dart';
import 'package:flutter_test/flutter_test.dart';

/// In-memory service that records what was sent.
class RecordingService implements AlertService {
  RecordingService(this.id, {this.requiredFields = const {AlertField.phone}, this.isAvailable = true});

  @override
  final String id;
  @override
  final Set<AlertField> requiredFields;
  @override
  final bool isAvailable;
  final sent = <(AlertRecipient, String)>[];

  @override
  String get displayName => id;
  @override
  String get description => '';
  @override
  String get setupHint => '';
  @override
  bool get isAutomatic => true;

  @override
  Future<Result<void>> send({required AlertRecipient recipient, required String message}) async {
    sent.add((recipient, message));
    return const Success(null);
  }
}

class DiscoveringService extends RecordingService implements AlertRecipientDiscovery {
  DiscoveringService() : super('chat', requiredFields: const {AlertField.chatId});

  @override
  Future<Result<String>> discoverChatId() async => const Success('42');
}

void main() {
  const left = LeftGeofence(
    trackerId: 'c82e183cf3c4',
    trackerName: 'rastreador',
    position: GeoPoint(-7.57, -35.002),
    center: GeoPoint(-7.5609, -35.002),
    distanceMeters: 1012.34,
    radiusMeters: 500,
  );

  test('left-geofence message', () {
    final text = const AlertMessageFormatter().format(left)!;
    expect(text, startsWith('ALERTA: rastreador saiu da área.'));
    expect(text, contains('Distância do centro: 1012.3 m'));
  });

  test('offline message and no alert on return', () {
    const offline = TrackerOffline(trackerId: 'rastreador', lastPosition: null, silence: Duration(seconds: 61));
    expect(const AlertMessageFormatter().format(offline), contains('Última localização recebida: nenhuma'));
    expect(const AlertMessageFormatter().format(const ReturnedToGeofence(trackerId: 't', position: GeoPoint(0, 0))), isNull);
  });

  group('AlertServiceRegistry', () {
    test('resolves the chosen service and falls back to the default', () {
      final a = RecordingService('a');
      final b = RecordingService('b');
      final off = RecordingService('off', isAvailable: false);
      final registry = AlertServiceRegistry(services: [a, b, off], defaultId: 'a');
      expect(registry.resolve('b'), same(b));
      expect(registry.resolve('off'), same(a), reason: 'unavailable service');
      expect(registry.resolve('missing'), same(a));
      expect(registry.resolve(''), same(a));
    });

    test('rejects a default that is not listed', () {
      expect(() => AlertServiceRegistry(services: [RecordingService('a')], defaultId: 'x'), throwsArgumentError);
    });
  });

  group('NotifyTrackerEvent', () {
    late RecordingService phoneService;
    late RecordingService keyService;
    late NotifyTrackerEvent notify;

    setUp(() {
      phoneService = RecordingService('phone');
      keyService = RecordingService('key', requiredFields: const {AlertField.phone, AlertField.apiKey});
      notify = NotifyTrackerEvent(
        registry: AlertServiceRegistry(services: [phoneService, keyService], defaultId: 'phone'),
        logger: const SilentLogger(),
      );
    });

    test('sends through the selected service', () async {
      final result = await notify(left, serviceId: 'phone', recipient: const AlertRecipient(phone: '5581999990000'));
      expect(result, isA<Success<void>>());
      expect(phoneService.sent.single.$2, startsWith('ALERTA'));
    });

    test('checks the fields required by the service', () async {
      final result = await notify(left, serviceId: 'key', recipient: const AlertRecipient(phone: '5581999990000'));
      expect((result as Failure).message, 'Defina a chave do serviço de alertas');
      expect(keyService.sent, isEmpty);
      final missingPhone = await notify(left, serviceId: 'phone', recipient: const AlertRecipient());
      expect((missingPhone as Failure).message, 'Defina o telefone de notificação para enviar alertas');
    });

    test('events without alert send nothing', () async {
      const back = ReturnedToGeofence(trackerId: 't', position: GeoPoint(0, 0));
      expect(await notify(back, serviceId: 'phone', recipient: const AlertRecipient()), isA<Success<void>>());
      expect(phoneService.sent, isEmpty);
    });
  });

  test('SendTestAlert sends the test text', () async {
    final service = RecordingService('phone');
    final send = SendTestAlert(
        registry: AlertServiceRegistry(services: [service], defaultId: 'phone'), logger: const SilentLogger());
    await send(serviceId: 'phone', recipient: const AlertRecipient(phone: '5581'));
    expect(service.sent.single.$2, SendTestAlert.message);
  });

  test('DiscoverAlertChat only works for services that support it', () async {
    final registry = AlertServiceRegistry(services: [RecordingService('phone'), DiscoveringService()], defaultId: 'phone');
    final discover = DiscoverAlertChat(registry);
    expect(discover.supports('phone'), isFalse);
    expect(discover.supports('chat'), isTrue);
    expect((await discover('chat') as Success<String>).value, '42');
    expect(await discover('phone'), isA<Failure<String>>());
  });
}
