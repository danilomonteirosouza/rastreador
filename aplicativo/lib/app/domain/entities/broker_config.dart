import 'package:equatable/equatable.dart';

/// MQTT broker connection parameters (TLS).
class BrokerConfig extends Equatable {
  const BrokerConfig({
    required this.host,
    required this.username,
    required this.password,
    required this.topic,
    this.port = 8883,
    String? clientId,
    this.keepAliveSeconds = 20,
    this.connectTimeout = const Duration(seconds: 10),
  }) : clientId = clientId ?? username;

  final String host;
  final int port;
  final String username;
  final String password;

  /// Subscribed topic (tracker positions).
  final String topic;

  /// Client id prefix (the repository appends a per-run suffix).
  final String clientId;

  final int keepAliveSeconds;
  final Duration connectTimeout;

  bool get isComplete => host.isNotEmpty && username.isNotEmpty && topic.isNotEmpty;

  @override
  List<Object?> get props => [host, port, username, password, topic, clientId, keepAliveSeconds, connectTimeout];

  /// Safe for logs (no password).
  @override
  String toString() => 'BrokerConfig(host: $host, port: $port, user: $username, topic: $topic)';
}
