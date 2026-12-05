// GNSS integrado ao A7670E (AT+CGNSS*).
#pragma once

#include "../core/logger.h"
#include "../hal/modem_at.h"
#include "../ports/i_position_provider.h"

class A7670Gnss : public IPositionProvider {
 public:
  A7670Gnss(ModemAt& modem, ILogger& log) : modem_(modem), log_(log) {}

  bool powerOn() override;
  /// Lê AT+CGNSSINFO (campos 5–8: latitude, N/S, longitude, E/W).
  bool read(GeoPosition& out) override;

  /// Interpreta a resposta de AT+CGNSSINFO; `false` sem fix válido.
  static bool parseInfo(const String& resp, GeoPosition& out, String& error);

 private:
  ModemAt& modem_;
  ILogger& log_;
};
