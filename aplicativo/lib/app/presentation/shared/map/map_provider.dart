import 'package:app/app/presentation/shared/map/map_scene.dart';
import 'package:flutter/widgets.dart';

/// Contract of every map service (open/closed: new services extend this
/// class; the rest of the app does not change).
abstract class MapProvider {
  const MapProvider();

  /// Stable id saved in the settings (e.g. `osm`).
  String get id;

  /// Name shown in the settings.
  String get displayName;

  /// `true` when the service needs a key/token that was not provided.
  bool get requiresMissingKey => false;

  /// Builds the widget that draws [scene].
  Widget buildMap(BuildContext context, MapScene scene);
}
