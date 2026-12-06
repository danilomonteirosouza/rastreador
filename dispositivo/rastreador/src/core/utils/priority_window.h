// Priority window: after an MQTT command arrives, non-critical tasks
// (GNSS, network supervision, reconnections) pause for a few seconds.
#pragma once

#include <Arduino.h>

class PriorityWindow {
 public:
  explicit PriorityWindow(unsigned long holdMs) : holdMs_(holdMs) {}

  void activate() {
    active_ = true;
    until_ = millis() + holdMs_;
  }

  /// Closes the window once the time is over.
  void refresh() {
    if (!active_) return;
    if ((long)(millis() - until_) >= 0) active_ = false;
  }

  /// `true` while non-critical tasks must wait.
  bool isActive() {
    refresh();
    return active_;
  }

 private:
  const unsigned long holdMs_;
  volatile bool active_ = false;
  volatile unsigned long until_ = 0;
};
