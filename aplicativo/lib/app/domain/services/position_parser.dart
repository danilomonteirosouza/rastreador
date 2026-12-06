import 'dart:convert';

import 'package:app/app/domain/entities/geo_point.dart';

/// Strategy that reads a position from a message payload.
///
/// To accept a new format, add an implementation to [CompositePositionParser]
/// (open/closed principle).
abstract interface class PositionParser {
  /// Position contained in [payload], or `null` if the format is unknown.
  GeoPoint? parse(String payload);
}

/// Firmware format: `latitude: -7.56, longitude: -35.00`.
class LabeledPositionParser implements PositionParser {
  const LabeledPositionParser();

  static final RegExp _pattern =
      RegExp(r'latitude:\s*([-+]?\d*\.?\d+)\s*,\s*longitude:\s*([-+]?\d*\.?\d+)', caseSensitive: false);

  @override
  GeoPoint? parse(String payload) {
    final match = _pattern.firstMatch(payload.trim());
    if (match == null) return null;
    return GeoPoint.tryCreate(double.parse(match.group(1)!), double.parse(match.group(2)!));
  }
}

/// JSON format: `{"lat": -7.56, "lng": -35.00}`.
class JsonPositionParser implements PositionParser {
  const JsonPositionParser();

  @override
  GeoPoint? parse(String payload) {
    final text = payload.trim();
    if (!text.startsWith('{')) return null;
    try {
      final data = jsonDecode(text);
      if (data is! Map) return null;
      final lat = data['lat'];
      final lng = data['lng'];
      if (lat is! num || lng is! num) return null;
      return GeoPoint.tryCreate(lat.toDouble(), lng.toDouble());
    } on FormatException {
      return null;
    }
  }
}

/// Plain pair: `-7.56, -35.00`.
class PlainPairPositionParser implements PositionParser {
  const PlainPairPositionParser();

  static final RegExp _pattern = RegExp(r'^\s*([-+]?\d*\.?\d+)\s*,\s*([-+]?\d*\.?\d+)\s*$');

  @override
  GeoPoint? parse(String payload) {
    final match = _pattern.firstMatch(payload);
    if (match == null) return null;
    return GeoPoint.tryCreate(double.parse(match.group(1)!), double.parse(match.group(2)!));
  }
}

/// Tries each strategy in order until one recognizes the format.
class CompositePositionParser implements PositionParser {
  const CompositePositionParser(this._parsers);

  /// Formats accepted today, by priority.
  factory CompositePositionParser.standard() => const CompositePositionParser(
      [LabeledPositionParser(), JsonPositionParser(), PlainPairPositionParser()]);

  final List<PositionParser> _parsers;

  @override
  GeoPoint? parse(String payload) {
    for (final parser in _parsers) {
      final position = parser.parse(payload);
      if (position != null) return position;
    }
    return null;
  }
}
