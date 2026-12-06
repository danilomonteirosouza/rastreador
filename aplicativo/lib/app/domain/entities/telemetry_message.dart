import 'package:app/app/domain/entities/geo_point.dart';
import 'package:equatable/equatable.dart';

/// Message received from the broker, already parsed.
class TelemetryMessage extends Equatable {
  const TelemetryMessage({required this.topic, required this.raw, required this.receivedAt, this.position});

  final String topic;

  /// Original payload text.
  final String raw;

  final DateTime receivedAt;

  /// Parsed position (`null` when the format is not recognized).
  final GeoPoint? position;

  @override
  List<Object?> get props => [topic, raw, receivedAt, position];
}
