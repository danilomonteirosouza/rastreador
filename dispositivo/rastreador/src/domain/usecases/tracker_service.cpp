#include "tracker_service.h"

#include "../../core/config/app_config.h"

void TrackerService::begin() {
  startCycle();
  lastCycleAt_ = millis();
}

void TrackerService::startCycle() {
  if (ready_ && !ready_()) return;
  if (state_ != State::Idle) return;
  if (priority_.isActive()) return;

  log_.step("GPS CYCLE START");
  attempts_ = 0;
  position_ = GeoPosition();
  state_ = State::PowerOn;
}

void TrackerService::process() {
  if (state_ == State::Idle) return;

  if (priority_.isActive()) {
    log_.info("GPS paused by MQTT priority");
    return;
  }

  switch (state_) {
    case State::PowerOn:
      log_.info("Turning GNSS on for a new cycle");
      if (!gnss_.powerOn()) {
        log_.err("Failed to turn GNSS on in this cycle");
        state_ = State::Idle;
        return;
      }
      log_.info("GNSS on. Waiting the initial window for the first fix");
      nextReadAt_ = millis() + cfg::kGpsInitialWaitMs;
      state_ = State::WaitBeforeRead;
      return;

    case State::WaitBeforeRead:
      if (millis() >= nextReadAt_) state_ = State::ReadAttempt;
      return;

    case State::ReadAttempt:
      attempts_++;
      log_.info("GPS read attempt " + String(attempts_) + "/" + String(cfg::kGpsMaxAttempts));

      if (gnss_.read(position_)) {
        log_.ok("GPS has valid coordinates");
        log_.info("Latitude: " + String(position_.latitude, 7));
        log_.info("Longitude: " + String(position_.longitude, 7));
        state_ = State::Publish;
        return;
      }

      if (attempts_ >= cfg::kGpsMaxAttempts) {
        log_.err("No GPS fix after several attempts");
        state_ = State::Idle;
        return;
      }

      nextReadAt_ = millis() + cfg::kGpsRetryWaitMs;
      state_ = State::WaitBeforeRead;
      return;

    case State::Publish: {
      String payload = position_.toPayload();
      log_.info("GPS payload: " + payload);
      if (publish_) publish_(cfg::kTopicPosition, payload);
      if (onPosition_) onPosition_(position_);
      state_ = State::Idle;
      return;
    }

    case State::Idle:
    default:
      return;
  }
}

void TrackerService::loop() {
  process();

  if (millis() - lastCycleAt_ >= cfg::kGpsIntervalMs) {
    log_.info("New GPS publishing cycle");
    startCycle();
    lastCycleAt_ = millis();
  }
}
