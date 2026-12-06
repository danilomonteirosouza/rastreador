// One output wired to the board (relay, siren, LED...), configured in the app.
#pragma once

#include <Arduino.h>

struct OutputSpec {
  String name;          // "Sirene"
  uint8_t pin = 0;      // ESP32 GPIO
  bool activeLow = false;
  String onCommand;     // "ligarSirene" (also "ligarSirene:15" = on for 15 s)
  String offCommand;    // "desligarSirene"
  uint32_t pulseSeconds = 0;  // > 0: turns itself off after this time

  bool on = false;
  unsigned long offAt = 0;  // millis() of the automatic off (0 = none)
};
