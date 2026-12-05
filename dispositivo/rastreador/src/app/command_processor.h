// Caso de uso: executar comandos remotos e responder com ACK.
#pragma once

#include <Arduino.h>

#include <functional>

#include "../core/logger.h"
#include "../core/network_state.h"
#include "../core/priority_window.h"
#include "../ports/i_actuator.h"

/// Publica [payload] em [topic]; devolve `true` se enviado.
using Publisher = std::function<bool(const String& topic, const String& payload)>;

class CommandProcessor {
 public:
  CommandProcessor(IActuator& actuator, NetworkState& state, PriorityWindow& priority, ILogger& log)
      : actuator_(actuator), state_(state), priority_(priority), log_(log) {}

  void setPublisher(Publisher publisher) { publish_ = publisher; }

  /// Trata a mensagem recebida: ativa a janela de prioridade, executa o
  /// comando (ligarMotor, desligarMotor, ligarLed, desligarLed) e publica o ACK.
  void handle(const String& topic, const String& payload);

  /// JSON do ACK: {"type":"ack","cmd":...,"status":...,"detail":...,"network":...,"millis":...}.
  String buildAck(const String& command, const String& status, const String& detail) const;

 private:
  IActuator& actuator_;
  NetworkState& state_;
  PriorityWindow& priority_;
  ILogger& log_;
  Publisher publish_;
};
