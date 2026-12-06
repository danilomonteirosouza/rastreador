// GNSS built into the A7670E (AT+CGNSS*).
#pragma once

#include "../../core/logging/logger.h"
#include "../../domain/repositories/i_position_provider.h"
#include "../datasources/modem_at.h"

class A7670Gnss : public IPositionProvider {
 public:
  A7670Gnss(ModemAt& modem, ILogger& log) : modem_(modem), log_(log) {}

  bool powerOn() override;
  /// Reads AT+CGNSSINFO (fields 5–8: latitude, N/S, longitude, E/W).
  bool read(GeoPosition& out) override;

  /// Parses an AT+CGNSSINFO answer; `false` without a valid fix.
  /// [noFix] tells "no fix yet" (warning) from a malformed answer (error).
  static bool parseInfo(const String& resp, GeoPosition& out, String& error, bool& noFix);

 private:
  ModemAt& modem_;
  ILogger& log_;
};
