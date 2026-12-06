// Contract: digital outputs of the board.
#pragma once

#include <Arduino.h>

class IOutputPort {
 public:
  virtual ~IOutputPort() = default;
  /// `false` for pins used by the modem, boot or GPS (never driven).
  virtual bool isAllowed(uint8_t pin) const = 0;
  virtual void configure(uint8_t pin) = 0;
  virtual void write(uint8_t pin, bool high) = 0;
  /// Allowed pins as a JSON array (for the app), e.g. [17,18,19].
  virtual String allowedJson() const = 0;
  /// Pins the board itself uses, as JSON objects {"pin":26,"use":"modem TX"}.
  virtual String reservedJson() const = 0;
};
