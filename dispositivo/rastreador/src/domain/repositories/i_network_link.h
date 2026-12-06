// Contract: internet link (4G, Wi-Fi...).
#pragma once

#include "../entities/link_status.h"

class INetworkLink {
 public:
  virtual ~INetworkLink() = default;
  /// Tries to bring the link up; on success, marks it as active.
  virtual bool connect() = 0;
  virtual void disconnect() = 0;
  /// Periodic health check (logged).
  virtual bool isHealthy() = 0;
  /// Extra diagnostics in the log (optional).
  virtual void logDiagnostics() {}
  /// Current state and the outcome of the last connection attempt.
  virtual LinkStatus status() { return LinkStatus(); }
};
