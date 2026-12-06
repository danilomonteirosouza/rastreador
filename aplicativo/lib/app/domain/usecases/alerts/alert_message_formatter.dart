import 'package:app/app/domain/entities/tracker_event.dart';

/// Turns tracker events into the alert text (user-facing, Portuguese).
///
/// Returns `null` for events that raise no alert (e.g. returning to the area).
class AlertMessageFormatter {
  const AlertMessageFormatter();

  String? format(TrackerEvent event) => switch (event) {
        LeftGeofence() => 'ALERTA: ${event.displayName} saiu da área'
            '${event.areaName.isNotEmpty ? ' ${event.areaName}' : ''}.\n'
            'Localização atual: ${event.position.format()}\n'
            'Centro da área: ${event.center.format()}\n'
            'Distância do centro: ${event.distanceMeters.toStringAsFixed(1)} m\n'
            'Raio configurado: ${event.radiusMeters.toStringAsFixed(1)} m',
        TrackerOffline() => 'ALERTA: ${event.displayName} está sem sinal'
            '${event.silence.inMinutes > 0 ? ' há ${event.silence.inMinutes} min' : ''}.\n'
            'Última localização recebida: ${event.lastPosition?.format() ?? 'nenhuma'}',
        ReturnedToGeofence() => null,
      };
}
