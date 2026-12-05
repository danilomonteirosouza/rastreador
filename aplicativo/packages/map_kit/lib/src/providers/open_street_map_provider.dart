import 'tile_map_provider.dart';

/// Provedor padrão: blocos públicos do OpenStreetMap (gratuito, sem chave).
///
/// Política de uso: https://operations.osmfoundation.org/policies/tiles/
/// (exige atribuição visível e identificação do aplicativo).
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
