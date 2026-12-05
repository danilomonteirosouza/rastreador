import 'dart:convert';

import 'package:bovitrace_core/bovitrace_core.dart';

/// Estratégia de leitura de posição a partir do texto de uma mensagem.
///
/// Para aceitar um novo formato, crie outra implementação e inclua-a no
/// [CompositePositionParser] (Open/Closed).
abstract interface class PositionParser {
  /// Posição contida em [payload], ou `null` se o formato não for reconhecido.
  GeoPoint? parse(String payload);
}

/// Formato publicado pelo firmware: `latitude: -7.56, longitude: -35.00`.
class LabeledPositionParser implements PositionParser {
  const LabeledPositionParser();

  static final RegExp _pattern = RegExp(
    r'latitude:\s*([-+]?\d*\.?\d+)\s*,\s*longitude:\s*([-+]?\d*\.?\d+)',
    caseSensitive: false,
  );

  @override
  GeoPoint? parse(String payload) {
    final match = _pattern.firstMatch(payload.trim());
    if (match == null) return null;
    return GeoPoint.tryCreate(double.parse(match.group(1)!), double.parse(match.group(2)!));
  }
}

/// Formato JSON: `{"lat": -7.56, "lng": -35.00}`.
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

/// Par simples: `-7.56, -35.00`.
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

/// Tenta cada estratégia, na ordem, até uma reconhecer o formato.
class CompositePositionParser implements PositionParser {
  const CompositePositionParser(this._parsers);

  /// Formatos aceitos hoje, na ordem de prioridade.
  factory CompositePositionParser.standard() => const CompositePositionParser([
        LabeledPositionParser(),
        JsonPositionParser(),
        PlainPairPositionParser(),
      ]);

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
