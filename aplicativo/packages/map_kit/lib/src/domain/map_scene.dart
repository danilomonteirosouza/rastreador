import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:equatable/equatable.dart';

/// Cerca virtual a ser desenhada no mapa.
class MapGeofence extends Equatable {
  const MapGeofence({required this.center, required this.radiusMeters});

  final GeoPoint center;
  final double radiusMeters;

  @override
  List<Object?> get props => [center, radiusMeters];
}

/// O que deve aparecer no mapa, descrito sem depender de nenhum motor de mapa.
///
/// Cada [MapProvider] recebe a cena e decide como desenhá-la.
class MapScene extends Equatable {
  const MapScene({
    this.trackerPosition,
    this.geofence,
    this.followZoom = 15,
    this.initialCenter = const GeoPoint(0, 0),
    this.initialZoom = 2,
  });

  /// Última posição do rastreador (`null` enquanto nada foi recebido).
  final GeoPoint? trackerPosition;

  /// Cerca virtual (`null` enquanto o centro não foi definido).
  final MapGeofence? geofence;

  /// Zoom aplicado ao centralizar o mapa em uma nova posição.
  final double followZoom;

  final GeoPoint initialCenter;
  final double initialZoom;

  @override
  List<Object?> get props => [trackerPosition, geofence, followZoom, initialCenter, initialZoom];
}
