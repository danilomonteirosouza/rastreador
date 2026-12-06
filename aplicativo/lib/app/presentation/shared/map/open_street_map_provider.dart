import 'package:app/app/presentation/shared/map/tile_map_provider.dart';

/// Default provider: public OpenStreetMap tiles (free, no key).
///
/// Usage policy: https://operations.osmfoundation.org/policies/tiles/
/// (requires visible attribution and an app identification).
class OpenStreetMapProvider extends TileMapProvider {
  const OpenStreetMapProvider();

  static const String providerId = 'osm';

  @override
  String get id => providerId;

  @override
  String get displayName => 'OpenStreetMap';

  @override
  String get urlTemplate => 'https://tile.openstreetmap.org/{z}/{x}/{y}.png';

  @override
  List<String> get attributions => const ['© OpenStreetMap contributors'];
}
