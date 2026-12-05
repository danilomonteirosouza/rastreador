import 'package:equatable/equatable.dart';

/// Parâmetros de conexão ao broker MQTT (TLS).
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

  /// Tópico assinado (posições do rastreador).
  final String topic;

  /// Identificador do cliente MQTT (padrão: o usuário).
  final String clientId;

  final int keepAliveSeconds;
  final Duration connectTimeout;

  bool get isComplete => host.isNotEmpty && username.isNotEmpty && topic.isNotEmpty;

  @override
  List<Object?> get props => [host, port, username, password, topic, clientId, keepAliveSeconds, connectTimeout];

  /// Versão segura para log (sem a senha).
  @override
  String toString() => 'BrokerConfig(host: $host, port: $port, user: $username, topic: $topic, clientId: $clientId)';
}
