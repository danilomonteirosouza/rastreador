import 'package:equatable/equatable.dart';

import 'geo_point.dart';

/// Eventos de negócio do rastreador, compartilhados entre módulos.
///
/// O módulo de monitoramento os produz e o módulo de alertas os consome, sem
/// que um conheça o outro: a ligação é feita pelo shell do aplicativo.
sealed class TrackerEvent extends Equatable {
  const TrackerEvent({required this.trackerId});

  /// Identificador do rastreador (hoje, o tópico MQTT).
  final String trackerId;
}

/// O animal saiu da cerca virtual.
final class LeftGeofence extends TrackerEvent {
  const LeftGeofence({
    required super.trackerId,
    required this.position,
    required this.center,
    required this.distanceMeters,
    required this.radiusMeters,
  });

  final GeoPoint position;
  final GeoPoint center;
  final double distanceMeters;
  final double radiusMeters;

  @override
  List<Object?> get props => [trackerId, position, center, distanceMeters, radiusMeters];
}

/// O animal voltou para dentro da cerca virtual.
final class ReturnedToGeofence extends TrackerEvent {
  const ReturnedToGeofence({required super.trackerId, required this.position});

  final GeoPoint position;

  @override
  List<Object?> get props => [trackerId, position];
}

/// O rastreador deixou de enviar posições dentro do tempo limite.
final class TrackerOffline extends TrackerEvent {
  const TrackerOffline({
    required super.trackerId,
    required this.lastPosition,
    required this.silence,
  });

  final GeoPoint? lastPosition;
  final Duration silence;

  @override
  List<Object?> get props => [trackerId, lastPosition, silence];
}
