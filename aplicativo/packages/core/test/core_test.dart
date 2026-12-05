import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:test/test.dart';

void main() {
  group('GeoPoint', () {
    test('tryCreate rejeita coordenadas fora dos limites', () {
      expect(GeoPoint.tryCreate(91, 0), isNull);
      expect(GeoPoint.tryCreate(0, -181), isNull);
      expect(GeoPoint.tryCreate(double.nan, 0), isNull);
      expect(GeoPoint.tryCreate(-7.56, -35.0), const GeoPoint(-7.56, -35.0));
    });

    test('format usa 7 casas decimais', () {
      expect(const GeoPoint(-7.5609, -35.002).format(), 'latitude: -7.5609000, longitude: -35.0020000');
    });
  });

  group('GeoMath.distanceMeters', () {
    test('é zero para o mesmo ponto', () {
      expect(GeoMath.distanceMeters(const GeoPoint(-7.56, -35), const GeoPoint(-7.56, -35)), 0);
    });

    test('1 grau de latitude ≈ 111,2 km', () {
      final d = GeoMath.distanceMeters(const GeoPoint(0, 0), const GeoPoint(1, 0));
      expect(d, closeTo(111195, 50));
    });
  });
}
