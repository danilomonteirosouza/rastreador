import 'package:app/app/domain/entities/geo_point.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter/widgets.dart';

/// An area (pasture) to draw.
class MapArea extends Equatable {
  const MapArea({required this.id, required this.center, required this.radiusMeters, this.label = '', this.breached = false});

  final String id;
  final GeoPoint center;
  final double radiusMeters;
  final String label;

  /// `true` when an animal of this area is outside (drawn in alert colors).
  final bool breached;

  @override
  List<Object?> get props => [id, center, radiusMeters, label, breached];
}

/// An animal to draw.
class MapAnimal extends Equatable {
  const MapAnimal({required this.id, required this.position, this.label = '', this.colorValue = 0xFF64FFDA, this.alert = false, this.silent = false, this.selected = false});

  final String id;
  final GeoPoint position;
  final String label;
  final int colorValue;
  final bool alert;
  final bool silent;
  final bool selected;

  @override
  List<Object?> get props => [id, position, label, colorValue, alert, silent, selected];
}

/// What the map must show, described without any map engine.
class MapScene extends Equatable {
  const MapScene({
    this.animals = const [],
    this.areas = const [],
    this.focus,
    this.focusRequest = 0,
    this.fitRequest = 0,
    this.followZoom = 16,
    this.initialCenter = const GeoPoint(-8.05, -35.0),
    this.initialZoom = 7,
    this.animalMarker,
    this.onAnimalTap,
    this.overlayPadding = EdgeInsets.zero,
  });

  final List<MapAnimal> animals;
  final List<MapArea> areas;

  /// Position to fly to when [focusRequest] changes (e.g. the selected animal).
  final GeoPoint? focus;
  final int focusRequest;

  /// Incrementing this number fits every animal and area on the screen.
  final int fitRequest;

  final double followZoom;

  /// Initial view before the first animal arrives (default: Pernambuco).
  final GeoPoint initialCenter;
  final double initialZoom;

  /// Optional custom marker; every provider has a default.
  final Widget Function(BuildContext context, MapAnimal animal)? animalMarker;
  final void Function(String id)? onAnimalTap;

  /// Area covered by panels over the map (attribution and fitting stay out of it).
  final EdgeInsets overlayPadding;

  @override
  List<Object?> get props =>
      [animals, areas, focus, focusRequest, fitRequest, followZoom, initialCenter, initialZoom, overlayPadding];
}
