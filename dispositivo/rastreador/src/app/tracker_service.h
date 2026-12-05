// Caso de uso: a cada minuto, obter a posição e publicá-la no broker.
//
// Máquina de estados não bloqueante:
// IDLE → POWER_ON → WAIT (30 s no 1º fix, 5 s entre tentativas) → READ → PUBLISH.
#pragma once

#include <Arduino.h>

#include <functional>

#include "../core/geo_position.h"
#include "../core/logger.h"
#include "../core/priority_window.h"
#include "../ports/i_position_provider.h"

class TrackerService {
 public:
  using Publisher = std::function<bool(const String& topic, const String& payload)>;
  using ReadyCheck = std::function<bool()>;

  TrackerService(IPositionProvider& gnss, PriorityWindow& priority, ILogger& log) : gnss_(gnss), priority_(priority), log_(log) {}

  void setPublisher(Publisher publisher) { publish_ = publisher; }
  /// `true` quando o sistema está pronto e o MQTT conectado.
  void setReadyCheck(ReadyCheck ready) { ready_ = ready; }

  /// Inicia o primeiro ciclo (chamado ao fim do setup).
  void begin();
  /// Avança a máquina de estados e inicia um ciclo a cada minuto.
  void loop();

 private:
  enum class State { Idle, PowerOn, WaitBeforeRead, ReadAttempt, Publish };

  void startCycle();
  void process();

  IPositionProvider& gnss_;
  PriorityWindow& priority_;
  ILogger& log_;
  Publisher publish_;
  ReadyCheck ready_;

  State state_ = State::Idle;
  unsigned long nextReadAt_ = 0;
  unsigned long lastCycleAt_ = 0;
  int attempts_ = 0;
  GeoPosition position_;
};
