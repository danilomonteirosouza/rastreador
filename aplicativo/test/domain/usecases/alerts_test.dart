import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/data/services/whatsapp_alert_channel.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/domain/usecases/alerts/alert_message_formatter.dart';
import 'package:app/app/domain/usecases/alerts/notify_tracker_event.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  const left = LeftGeofence(
    trackerId: 'rastreador',
    position: GeoPoint(-7.57, -35.002),
    center: GeoPoint(-7.5609, -35.002),
    distanceMeters: 1012.34,
    radiusMeters: 500,
  );

  test('left-geofence message', () {
    final text = const AlertMessageFormatter().format(left)!;
    expect(text, startsWith('ALERTA: o tópico rastreador saiu da área de atuação.'));
    expect(text, contains('Distância do centro: 1012.3 m'));
  });

  test('offline message and no alert on return', () {
    const offline = TrackerOffline(trackerId: 'rastreador', lastPosition: null, silence: Duration(seconds: 61));
    expect(const AlertMessageFormatter().format(offline), contains('Última localização recebida: nenhuma'));
    expect(const AlertMessageFormatter().format(const ReturnedToGeofence(trackerId: 't', position: GeoPoint(0, 0))), isNull);
  });

  test('WhatsApp link keeps digits only and encodes the text', () {
    expect(WhatsAppAlertChannel.buildUri('+55 (81) 99999-0000', 'olá mundo').toString(),
        'https://wa.me/5581999990000?text=ol%C3%A1%20mundo');
  });

  test('NotifyTrackerEvent requires a phone and uses the channel', () async {
    Uri? opened;
    final notify = NotifyTrackerEvent(
      channel: WhatsAppAlertChannel(opener: (u) async {
        opened = u;
        return true;
      }),
      logger: const SilentLogger(),
    );
    expect(await notify(left, recipient: ''), isA<Failure<void>>());
    expect(opened, isNull);
    expect(await notify(left, recipient: '5581999990000'), isA<Success<void>>());
    expect(opened!.host, 'wa.me');
  });
}
