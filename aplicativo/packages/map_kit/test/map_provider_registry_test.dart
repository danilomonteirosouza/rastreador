import 'package:bovitrace_map_kit/bovitrace_map_kit.dart';
import 'package:flutter_test/flutter_test.dart';

/// Exemplo de serviço pago: basta estender a classe-base.
class _PaidProvider extends TileMapProvider {
  const _PaidProvider(this.apiKey);

  final String apiKey;

  @override
  String get id => 'pago';

  @override
  String get displayName => 'Serviço pago';

  @override
  String get urlTemplate => 'https://tiles.exemplo.com/{z}/{x}/{y}.png?key={key}';

  @override
  Map<String, String> get urlParameters => {'key': apiKey};

  @override
  List<String> get attributions => const ['© Exemplo'];

  @override
  bool get requiresMissingKey => apiKey.isEmpty;
}

void main() {
  test('OpenStreetMap é o padrão e tem atribuição', () {
    const osm = OpenStreetMapProvider();
    expect(osm.id, 'osm');
    expect(osm.attributions.single, contains('OpenStreetMap'));
  });

  test('resolve o provedor escolhido ou cai no padrão', () {
    final registry = MapProviderRegistry(
      providers: const [OpenStreetMapProvider(), _PaidProvider('abc')],
      defaultId: 'osm',
    );
    expect(registry.resolve('pago').id, 'pago');
    expect(registry.resolve('inexistente').id, 'osm');
    expect(registry.resolve(null).id, 'osm');
  });

  test('serviço sem chave não é usado', () {
    final registry = MapProviderRegistry(
      providers: const [OpenStreetMapProvider(), _PaidProvider('')],
      defaultId: 'osm',
    );
    expect(registry.resolve('pago').id, 'osm');
  });

  test('padrão inexistente é recusado', () {
    expect(() => MapProviderRegistry(providers: const [OpenStreetMapProvider()], defaultId: 'x'), throwsArgumentError);
  });

}
