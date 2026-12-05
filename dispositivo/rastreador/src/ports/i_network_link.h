// Porta: enlace de internet (4G, Wi-Fi...).
#pragma once

class INetworkLink {
 public:
  virtual ~INetworkLink() = default;
  /// Tenta estabelecer o enlace; em caso de sucesso, marca-o como ativo.
  virtual bool connect() = 0;
  virtual void disconnect() = 0;
  /// Verificação periódica de saúde (com log).
  virtual bool isHealthy() = 0;
};
