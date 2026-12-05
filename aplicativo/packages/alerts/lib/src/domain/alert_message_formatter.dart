import 'package:bovitrace_core/bovitrace_core.dart';

/// Converte eventos do rastreador no texto do alerta.
///
/// Devolve `null` para eventos que não geram alerta (ex.: retorno à cerca).
class AlertMessageFormatter {
  const AlertMessageFormatter();

  String? format(TrackerEvent event) => switch (event) {
        LeftGeofence() => 'ALERTA: o tópico ${event.trackerId} saiu da área de atuação.\n'
            'Localização atual: ${event.position.format()}\n'
            'Centro da área: ${event.center.format()}\n'
            'Distância do centro: ${event.distanceMeters.toStringAsFixed(1)} m\n'
            'Raio configurado: ${event.radiusMeters.toStringAsFixed(1)} m',
        TrackerOffline() => 'ALERTA: o tópico ${event.trackerId} está desconectado.\n'
            'Última localização recebida: ${event.lastPosition?.format() ?? 'nenhuma'}',
        ReturnedToGeofence() => null,
      };
}
