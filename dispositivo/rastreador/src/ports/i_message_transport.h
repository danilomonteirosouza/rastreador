// Porta: transporte de mensagens com o broker (MQTT pelo modem ou pelo Wi-Fi).
#pragma once

#include <Arduino.h>

#include <functional>

/// Recebe cada mensagem que chega no tópico assinado.
using MessageHandler = std::function<void(const String& topic, const String& payload)>;

class IMessageTransport {
 public:
  virtual ~IMessageTransport() = default;
  /// Configura o cliente para a interface ativa (sem conectar).
  virtual void prepare() = 0;
  /// Conecta ao broker, publica a mensagem inicial e assina o tópico de comandos.
  virtual bool connect() = 0;
  virtual bool isConnected() = 0;
  virtual bool publish(const String& topic, const String& payload) = 0;
  virtual void stop() = 0;
  /// Serviço periódico (keep-alive e recebimento), chamado no loop.
  virtual void loop() = 0;
  virtual void setMessageHandler(MessageHandler handler) = 0;
};
