// Contract: sends text messages (SMS) through the cellular network.
#pragma once

#include <Arduino.h>

class ISmsSender {
 public:
  virtual ~ISmsSender() = default;
  /// `true` when the SIM is registered on a cellular network; otherwise [reason] says why.
  virtual bool canSend(String& reason) = 0;
  /// Sends [text] (plain ASCII, up to 160 characters) to [to] (+55...). On failure [error] says why.
  virtual bool send(const String& to, const String& text, String& error) = 0;
};
