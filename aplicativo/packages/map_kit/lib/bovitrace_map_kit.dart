/// Mapa agnóstico do BoviTrace.
///
/// Para usar outro serviço de mapa:
/// * serviços de blocos (raster XYZ: MapTiler, Mapbox, Esri, Thunderforest...):
///   estenda [TileMapProvider] e informe a URL, a atribuição e a chave;
/// * motores próprios (ex.: Google Maps): estenda [MapProvider] e implemente
///   [MapProvider.buildMap].
/// Depois, registre o provedor no [MapProviderRegistry] montado pelo shell.
library;

export 'src/domain/map_provider.dart';
export 'src/domain/map_provider_registry.dart';
export 'src/domain/map_scene.dart';
export 'src/providers/open_street_map_provider.dart';
export 'src/providers/tile_map_provider.dart';
