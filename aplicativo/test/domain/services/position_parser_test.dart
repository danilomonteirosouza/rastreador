import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/services/position_parser.dart';
import 'package:flutter_test/flutter_test.dart';

class _FixedParser implements PositionParser {
  @override
  GeoPoint? parse(String payload) => const GeoPoint(1, 2);
}

void main() {
  final parser = CompositePositionParser.standard();
  const expected = GeoPoint(-7.5609, -35.002);

  test('firmware format (labeled latitude/longitude)', () {
    expect(parser.parse('latitude: -7.5609, longitude: -35.0020'), expected);
    expect(parser.parse('LATITUDE:-7.5609 ,LONGITUDE: -35.0020'), expected);
  });

  test('JSON format', () {
    expect(parser.parse('{"lat": -7.5609, "lng": -35.002}'), expected);
    expect(parser.parse('{"lat": "x", "lng": 1}'), isNull);
    expect(parser.parse('{broken'), isNull);
  });

  test('plain pair', () => expect(parser.parse(' -7.5609 , -35.002 '), expected));

  test('unknown or out-of-range payloads return null', () {
    expect(parser.parse('Communication working properly'), isNull);
    expect(parser.parse('latitude: 95, longitude: 10'), isNull);
  });

  test('new strategies plug in without changing the existing ones', () {
    expect(CompositePositionParser([_FixedParser(), const LabeledPositionParser()]).parse('anything'), const GeoPoint(1, 2));
  });
}
