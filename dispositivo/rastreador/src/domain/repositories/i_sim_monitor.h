// Contract: SIM card presence, with debounce for removal and reinsertion.
#pragma once

class ISimMonitor {
 public:
  virtual ~ISimMonitor() = default;
  virtual bool isReady() = 0;
  /// Waits up to [timeoutMs] for the SIM to be ready.
  virtual bool waitForReady(unsigned long timeoutMs) = 0;
  /// `true` after consecutive "absent" readings (latched).
  virtual bool detectConfirmedRemoval() = 0;
  /// `true` after consecutive "ready" readings.
  virtual bool detectConfirmedReady() = 0;
  virtual void resetDebounce() = 0;
};
