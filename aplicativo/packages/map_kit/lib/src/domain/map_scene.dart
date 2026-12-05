import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter/widgets.dart';

/// Cerca virtual a ser desenhada no mapa.
class MapGeofence extends Equatable {
  const MapGeofence({required this.center, required this.radiusMeters, this.breached = false});

  final GeoPoint center;
  final double radiusMeters;

  /// `true` quando o rastreador está fora da cerca (desenho em alerta).
  final bool breached;

  @override
  List<Object?> get props => [center, radiusMeters, breached];
}

/// O que deve aparecer no mapa, descrito sem depender de nenhum motor de mapa.
///
/// Cada [MapProvider] recebe a cena e decide como desenhá-la.
class MapScene extends Equatable {
  const MapScene({
    this.trackerPosition,
    this.geofence,
    this.followZoom = 15,
    this.initialCenter = const GeoPoint(-8.05, -35.0),
    this.initialZoom = 7,
    this.recenterRequest = 0,
    this.trackerMarker,
    this.centerMarker,
    this.overlayPadding = EdgeInsets.zero,
  });

  /// Última posição do rastreador (`null` enquanto nada foi recebido).
  final GeoPoint? trackerPosition;

  /// Cerca virtual (`null` enquanto o centro não foi definido).
  final MapGeofence? geofence;

  /// Zoom aplicado ao centralizar o mapa em uma nova posição.
  final double followZoom;

  /// Vista inicial antes da primeira posição (padrão: Pernambuco).
  final GeoPoint initialCenter;
  final double initialZoom;

  /// Incrementar este número pede ao mapa que volte a centralizar no rastreador.
  final int recenterRequest;

  /// Marcadores personalizados (opcionais); cada provedor tem um padrão.
  final WidgetBuilder? trackerMarker;
  final WidgetBuilder? centerMarker;

  /// Área ocupada por painéis sobre o mapa (a atribuição fica fora dela).
  final EdgeInsets overlayPadding;

  @override
  List<Object?> get props => [trackerPosition, geofence, followZoom, initialCenter, initialZoom, recenterRequest, overlayPadding];
}
