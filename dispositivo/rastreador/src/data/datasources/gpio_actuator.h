// Project outputs on GPIO: motor (GPIO 17, active high) and external LED
// (GPIO 33, active low).
#pragma once

#include <Arduino.h>

#include "../../domain/repositories/i_actuator.h"

class GpioActuator : public IActuator {
 public:
  GpioActuator(uint8_t motorPin, uint8_t ledPin) : motorPin_(motorPin), ledPin_(ledPin) {}

  /// Safe initial state: motor off, LED off.
  void begin() {
    pinMode(motorPin_, OUTPUT);
    pinMode(ledPin_, OUTPUT);
    digitalWrite(motorPin_, LOW);
    digitalWrite(ledPin_, HIGH);
  }

  void motorOn() override { digitalWrite(motorPin_, HIGH); }
  void motorOff() override { digitalWrite(motorPin_, LOW); }
  void ledOn() override { digitalWrite(ledPin_, LOW); }
  void ledOff() override { digitalWrite(ledPin_, HIGH); }

 private:
  const uint8_t motorPin_;
  const uint8_t ledPin_;
};
