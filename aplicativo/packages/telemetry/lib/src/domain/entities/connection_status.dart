/// Estado da conexão com o broker.
enum ConnectionStatus {
  disconnected,
  connecting,
  connected;

  bool get isConnected => this == ConnectionStatus.connected;
}
