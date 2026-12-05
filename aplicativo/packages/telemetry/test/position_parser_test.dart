import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:bovitrace_telemetry/bovitrace_telemetry.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  final parser = CompositePositionParser.standard();
  const expected = GeoPoint(-7.5609, -35.002);

  test('formato do firmware (latitude/longitude rotulados)', () {
    expect(parser.parse('latitude: -7.5609, longitude: -35.0020'), expected);
    expect(parser.parse('LATITUDE:-7.5609 ,LONGITUDE: -35.0020'), expected);
  });

  test('formato JSON', () {
    expect(parser.parse('{"lat": -7.5609, "lng": -35.002}'), expected);
    expect(parser.parse('{"lat": "x", "lng": 1}'), isNull);
    expect(parser.parse('{quebrado'), isNull);
  });

  test('par simples', () {
    expect(parser.parse(' -7.5609 , -35.002 '), expected);
  });

  test('formatos desconhecidos ou fora dos limites devolvem null', () {
    expect(parser.parse('Communication working properly'), isNull);
    expect(parser.parse('latitude: 95, longitude: 10'), isNull);
  });

  test('novas estratégias entram sem alterar as existentes', () {
    final custom = CompositePositionParser([_FixedParser(), const LabeledPositionParser()]);
    expect(custom.parse('qualquer'), const GeoPoint(1, 2));
  });
}

class _FixedParser implements PositionParser {
  @override
  GeoPoint? parse(String payload) => const GeoPoint(1, 2);
}
