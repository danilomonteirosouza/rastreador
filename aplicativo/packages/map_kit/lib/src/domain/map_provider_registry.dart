import 'map_provider.dart';

/// Catálogo dos serviços de mapa disponíveis no aplicativo.
class MapProviderRegistry {
  MapProviderRegistry({
    required List<MapProvider> providers,
    required this.defaultId,
  }) : _providers = {for (final p in providers) p.id: p} {
    if (!_providers.containsKey(defaultId)) {
      throw ArgumentError.value(defaultId, 'defaultId', 'provedor padrão não registrado');
    }
  }

  final Map<String, MapProvider> _providers;
  final String defaultId;

  List<MapProvider> get providers => List.unmodifiable(_providers.values);

  MapProvider get defaultProvider => _providers[defaultId]!;

  /// Provedor com o [id] informado; usa o padrão se não existir ou se faltar a chave.
  MapProvider resolve(String? id) {
    final provider = _providers[id];
    if (provider == null || provider.requiresMissingKey) return defaultProvider;
    return provider;
  }
}
