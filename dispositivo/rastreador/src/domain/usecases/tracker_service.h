// Use case: every minute, read the position and publish it to the broker.
//
// Non-blocking state machine:
// IDLE → POWER_ON → WAIT (30 s for the first fix, 5 s between tries) → READ → PUBLISH.
#pragma once

#include <Arduino.h>

#include <functional>

#include "../../core/logging/logger.h"
#include "../../core/utils/priority_window.h"
#include "../entities/geo_position.h"
#include "../entities/device_topics.h"
#include "../repositories/i_position_provider.h"

class TrackerService {
 public:
  using Publisher = std::function<bool(const String& topic, const String& payload)>;
  using ReadyCheck = std::function<bool()>;
  using PositionListener = std::function<void(const GeoPosition&)>;

  TrackerService(IPositionProvider& gnss, const DeviceTopics& topics, PriorityWindow& priority, ILogger& log)
      : gnss_(gnss), topics_(topics), priority_(priority), log_(log) {}

  void setPublisher(Publisher publisher) { publish_ = publisher; }
  /// `true` when the system is ready and MQTT is connected.
  void setReadyCheck(ReadyCheck ready) { ready_ = ready; }
  /// Called with every valid GPS position (e.g. the device-side geofence).
  void setPositionListener(PositionListener listener) { onPosition_ = listener; }

  /// Starts the first cycle (end of setup).
  void begin();
  /// Advances the state machine and starts a new cycle every minute.
  void loop();

 private:
  enum class State { Idle, PowerOn, WaitBeforeRead, ReadAttempt, Publish };

  void startCycle();
  void process();

  IPositionProvider& gnss_;
  const DeviceTopics& topics_;
  PriorityWindow& priority_;
  ILogger& log_;
  Publisher publish_;
  ReadyCheck ready_;
  PositionListener onPosition_;

  State state_ = State::Idle;
  unsigned long nextReadAt_ = 0;
  unsigned long lastCycleAt_ = 0;
  int attempts_ = 0;
  GeoPosition position_;
};
