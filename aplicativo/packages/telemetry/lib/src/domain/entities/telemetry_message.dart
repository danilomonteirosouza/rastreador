import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:equatable/equatable.dart';

/// Mensagem recebida do broker, já interpretada.
class TelemetryMessage extends Equatable {
  const TelemetryMessage({
    required this.topic,
    required this.raw,
    required this.receivedAt,
    this.position,
  });

  final String topic;

  /// Texto original da mensagem.
  final String raw;

  final DateTime receivedAt;

  /// Posição extraída (`null` se o formato não foi reconhecido).
  final GeoPoint? position;

  @override
  List<Object?> get props => [topic, raw, receivedAt, position];
}
