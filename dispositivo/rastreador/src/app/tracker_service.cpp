#include "tracker_service.h"

#include "../config/app_config.h"

void TrackerService::begin() {
  startCycle();
  lastCycleAt_ = millis();
}

void TrackerService::startCycle() {
  if (ready_ && !ready_()) return;
  if (state_ != State::Idle) return;
  if (priority_.isActive()) return;

  log_.step("INICIO DO CICLO DE GPS");
  attempts_ = 0;
  position_ = GeoPosition();
  state_ = State::PowerOn;
}

void TrackerService::process() {
  if (state_ == State::Idle) return;

  if (priority_.isActive()) {
    log_.info("GPS pausado por prioridade MQTT");
    return;
  }

  switch (state_) {
    case State::PowerOn:
      log_.info("Ativando GNSS para novo ciclo");
      if (!gnss_.powerOn()) {
        log_.err("Falha ao ativar GNSS neste ciclo");
        state_ = State::Idle;
        return;
      }
      log_.info("GNSS ligado. Aguardando janela inicial para primeiro fix");
      nextReadAt_ = millis() + cfg::kGpsInitialWaitMs;
      state_ = State::WaitBeforeRead;
      return;

    case State::WaitBeforeRead:
      if (millis() >= nextReadAt_) state_ = State::ReadAttempt;
      return;

    case State::ReadAttempt:
      attempts_++;
      log_.info("Tentativa de leitura GPS " + String(attempts_) + "/" + String(cfg::kGpsMaxAttempts));

      if (gnss_.read(position_)) {
        log_.ok("GPS com coordenadas válidas");
        log_.info("Latitude: " + String(position_.latitude, 7));
        log_.info("Longitude: " + String(position_.longitude, 7));
        state_ = State::Publish;
        return;
      }

      if (attempts_ >= cfg::kGpsMaxAttempts) {
        log_.err("Não foi possível obter GPS após várias tentativas");
        state_ = State::Idle;
        return;
      }

      nextReadAt_ = millis() + cfg::kGpsRetryWaitMs;
      state_ = State::WaitBeforeRead;
      return;

    case State::Publish: {
      String payload = position_.toPayload();
      log_.info("Payload GPS: " + payload);
      if (publish_) publish_(cfg::kTopicPosition, payload);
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
    log_.info("Novo ciclo de publicação de GPS");
    startCycle();
    lastCycleAt_ = millis();
  }
}
