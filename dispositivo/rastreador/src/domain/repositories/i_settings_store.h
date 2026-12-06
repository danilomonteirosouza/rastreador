// Contract: persistent storage of the device settings.
#pragma once

#include "../entities/device_settings.h"

class ISettingsStore {
 public:
  virtual ~ISettingsStore() = default;
  /// `false` when nothing was saved yet (factory defaults stay in [out]).
  virtual bool load(DeviceSettings& out) = 0;
  virtual bool save(const DeviceSettings& settings) = 0;
};
