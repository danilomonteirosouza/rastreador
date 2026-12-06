import 'package:app/app/core/utils/geo_math.dart';
import 'package:app/app/core/utils/text_validators.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  group('GeoMath.distanceMeters', () {
    test('is zero for the same point', () => expect(GeoMath.distanceMeters(-7.56, -35, -7.56, -35), 0));
    test('one degree of latitude ≈ 111.2 km', () => expect(GeoMath.distanceMeters(0, 0, 1, 0), closeTo(111195, 50)));
  });

  group('TextValidators', () {
    test('e-mail', () {
      expect(TextValidators.email('a@b.com'), isNull);
      expect(TextValidators.email('a@b'), isNotNull);
      expect(TextValidators.email(''), isNotNull);
    });

    test('password needs 8+ characters mixing letters and digits', () {
      expect(TextValidators.password('abc12345'), isNull);
      expect(TextValidators.password('abcdefgh'), isNotNull);
      expect(TextValidators.password('a1'), isNotNull);
    });

    test('strength grows with complexity', () {
      expect(TextValidators.strength('abc'), lessThan(TextValidators.strength('abc12345')));
      expect(TextValidators.strength('Abc12345!longa'), 1.0);
    });
  });
}
