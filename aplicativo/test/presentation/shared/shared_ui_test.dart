import 'dart:io';

import 'package:app/app/presentation/shared/animations/bovi_lottie.dart';
import 'package:app/app/presentation/shared/map/map_provider_registry.dart';
import 'package:app/app/presentation/shared/map/open_street_map_provider.dart';
import 'package:app/app/presentation/shared/map/tile_map_provider.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:lottie/lottie.dart';

/// Paid service example: extending the base class is enough.
class _PaidProvider extends TileMapProvider {
  const _PaidProvider(this.apiKey);

  final String apiKey;

  @override
  String get id => 'paid';
  @override
  String get displayName => 'Paid service';
  @override
  String get urlTemplate => 'https://tiles.example.com/{z}/{x}/{y}.png?key={key}';
  @override
  Map<String, String> get urlParameters => {'key': apiKey};
  @override
  List<String> get attributions => const ['© Example'];
  @override
  bool get requiresMissingKey => apiKey.isEmpty;
}

void main() {
  for (final animation in BoviAnimation.values) {
    test('${animation.name} is a valid Lottie file', () async {
      final composition = await LottieComposition.fromBytes(await File(animation.assetPath).readAsBytes());
      expect(composition.duration.inMilliseconds, greaterThan(500));
      expect(composition.layers, isNotEmpty);
    });
  }

  test('palette keeps text/background contrast', () {
    expect(BoviColors.textPrimary.computeLuminance(), greaterThan(0.8));
    expect(BoviColors.background.computeLuminance(), lessThan(0.02));
  });

  test('map registry resolves the chosen provider or falls back to the default', () {
    final registry =
        MapProviderRegistry(providers: const [OpenStreetMapProvider(), _PaidProvider('abc')], defaultId: 'osm');
    expect(registry.resolve('paid').id, 'paid');
    expect(registry.resolve('unknown').id, 'osm');
    final noKey = MapProviderRegistry(providers: const [OpenStreetMapProvider(), _PaidProvider('')], defaultId: 'osm');
    expect(noKey.resolve('paid').id, 'osm');
    expect(() => MapProviderRegistry(providers: const [OpenStreetMapProvider()], defaultId: 'x'), throwsArgumentError);
  });
}
