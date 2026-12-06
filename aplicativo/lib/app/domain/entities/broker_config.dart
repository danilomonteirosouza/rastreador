import 'package:equatable/equatable.dart';

/// MQTT broker connection parameters.
class BrokerConfig extends Equatable {
  const BrokerConfig({
    required this.host,
    required this.username,
    required this.password,
    required this.topic,
    this.port = 8883,
    this.tls = true,
    this.caPem = '',
    String? clientId,
    this.keepAliveSeconds = 20,
    this.connectTimeout = const Duration(seconds: 10),
  }) : clientId = clientId ?? username;

  final String host;
  final int port;

  /// TLS (default). Off only for a broker on a private network.
  final bool tls;

  /// Root certificate (PEM) of a broker outside the public authorities; empty
  /// = the phone's trusted authorities.
  final String caPem;
  final String username;
  final String password;

  /// Root of the device topics (`<topic>/<device id>/...`, default "rastreador").
  final String topic;

  /// Client id prefix (the repository appends a per-run suffix).
  final String clientId;

  final int keepAliveSeconds;
  final Duration connectTimeout;

  bool get isComplete => host.isNotEmpty && username.isNotEmpty && topic.isNotEmpty;

  @override
  List<Object?> get props => [host, port, tls, caPem, username, password, topic, clientId, keepAliveSeconds, connectTimeout];

  /// Safe for logs (no password).
  @override
  String toString() => 'BrokerConfig(host: $host, port: $port, tls: $tls, ca: ${caPem.isEmpty ? '-' : 'custom'}, '
      'user: $username, topic: $topic)';
}
