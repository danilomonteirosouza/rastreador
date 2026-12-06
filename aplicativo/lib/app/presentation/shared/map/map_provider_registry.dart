import 'package:app/app/presentation/shared/map/map_provider.dart';

/// Catalog of the map services available in the app.
class MapProviderRegistry {
  MapProviderRegistry({required List<MapProvider> providers, required this.defaultId})
      : _providers = {for (final p in providers) p.id: p} {
    if (!_providers.containsKey(defaultId)) {
      throw ArgumentError.value(defaultId, 'defaultId', 'default provider not registered');
    }
  }

  final Map<String, MapProvider> _providers;
  final String defaultId;

  List<MapProvider> get providers => List.unmodifiable(_providers.values);

  MapProvider get defaultProvider => _providers[defaultId]!;

  /// Provider with [id]; falls back to the default when unknown or missing its key.
  MapProvider resolve(String? id) {
    final provider = _providers[id];
    if (provider == null || provider.requiresMissingKey) return defaultProvider;
    return provider;
  }
}
