import 'package:bovitrace_alerts/bovitrace_alerts.dart';
import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  const left = LeftGeofence(
    trackerId: 'rastreador',
    position: GeoPoint(-7.57, -35.002),
    center: GeoPoint(-7.5609, -35.002),
    distanceMeters: 1012.34,
    radiusMeters: 500,
  );

  test('mensagem de saída da área', () {
    final text = const AlertMessageFormatter().format(left)!;
    expect(text, startsWith('ALERTA: o tópico rastreador saiu da área de atuação.'));
    expect(text, contains('Distância do centro: 1012.3 m'));
    expect(text, contains('Raio configurado: 500.0 m'));
  });

  test('mensagem de rastreador desconectado', () {
    const offline = TrackerOffline(trackerId: 'rastreador', lastPosition: null, silence: Duration(seconds: 61));
    expect(const AlertMessageFormatter().format(offline), contains('Última localização recebida: nenhuma'));
  });

  test('retorno à cerca não gera alerta', () {
    const back = ReturnedToGeofence(trackerId: 't', position: GeoPoint(0, 0));
    expect(const AlertMessageFormatter().format(back), isNull);
  });

  test('link do WhatsApp só com dígitos e texto codificado', () {
    final uri = WhatsAppAlertChannel.buildUri('+55 (81) 99999-0000', 'olá mundo');
    expect(uri.toString(), 'https://wa.me/5581999990000?text=ol%C3%A1%20mundo');
  });

  test('envio usa o canal e exige telefone', () async {
    Uri? opened;
    final channel = WhatsAppAlertChannel(opener: (u) async {
      opened = u;
      return true;
    });
    final send = SendTrackerAlert(channel: channel, logger: const SilentLogger());

    expect(await send(left, recipient: ''), isA<Failure<void>>());
    expect(opened, isNull);

    expect(await send(left, recipient: '5581999990000'), isA<Success<void>>());
    expect(opened!.host, 'wa.me');
  });
}
