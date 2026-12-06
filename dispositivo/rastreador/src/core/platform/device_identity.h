// Unique device id read from the ESP32 chip (factory MAC): the same firmware
// runs on every board and each one identifies itself – no per-board setup.
#pragma once

#include <Arduino.h>

/// 12 lowercase hex characters, in MAC byte order (e.g. "c82e183c0a24").
inline String deviceIdFromChip() {
  uint64_t mac = ESP.getEfuseMac();
  char text[13];
  for (int i = 0; i < 6; i++) snprintf(text + 2 * i, 3, "%02x", static_cast<unsigned>((mac >> (8 * i)) & 0xFF));
  return String(text);
}
