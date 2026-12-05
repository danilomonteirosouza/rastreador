// Janela de prioridade: ao receber um comando MQTT, tarefas não críticas
// (GPS, supervisão de rede, reconexões) ficam pausadas por alguns segundos.
#pragma once

#include <Arduino.h>

class PriorityWindow {
 public:
  explicit PriorityWindow(unsigned long holdMs) : holdMs_(holdMs) {}

  void activate() {
    active_ = true;
    until_ = millis() + holdMs_;
  }

  /// Encerra a janela se o tempo acabou.
  void refresh() {
    if (!active_) return;
    if ((long)(millis() - until_) >= 0) active_ = false;
  }

  /// `true` enquanto as tarefas não críticas devem aguardar.
  bool isActive() {
    refresh();
    return active_;
  }

 private:
  const unsigned long holdMs_;
  volatile bool active_ = false;
  volatile unsigned long until_ = 0;
};
