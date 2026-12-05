// MQTT(S) nativo do modem A7670E (comandos AT+CMQTT*), usado no 4G.
#pragma once

#include "../core/logger.h"
#include "../core/network_state.h"
#include "../core/priority_window.h"
#include "../hal/modem_at.h"
#include "../ports/i_message_transport.h"

class ModemMqttTransport : public IMessageTransport {
 public:
  ModemMqttTransport(ModemAt& modem, NetworkState& state, PriorityWindow& priority, ILogger& log)
      : modem_(modem), state_(state), priority_(priority), log_(log) {}

  void prepare() override;
  /// Até 5 tentativas: TLS, serviço, cliente, CONNECT; depois publica a
  /// mensagem inicial e assina o tópico de comandos.
  bool connect() override;
  bool isConnected() override { return connected_; }
  bool publish(const String& topic, const String& payload) override { return publish(topic, payload, 1, 60, false); }
  void stop() override;
  /// Lê as linhas não solicitadas do modem (mensagens recebidas, desconexão).
  void loop() override;
  void setMessageHandler(MessageHandler handler) override { handler_ = handler; }

  bool publish(const String& topic, const String& payload, int qos, int timeoutSec, bool retained);
  bool subscribe(const String& topic, int qos = 1);

 private:
  bool hasCertificate(const String& filename);
  bool uploadCertificate(const String& filename, const char* pem);
  bool ensureRootCertificate();
  bool configureTls();
  bool startService();
  bool acquireClient(const String& clientId);
  bool connectBroker(const String& clientId);
  /// Aguarda "+<urc>: 0,0" (sucesso) ou "+<urc>: 0,<erro>".
  bool waitResult(String& resp, const String& urc, uint32_t timeoutMs, const String& okLog);
  void processLine(const String& raw);

  ModemAt& modem_;
  NetworkState& state_;
  PriorityWindow& priority_;
  ILogger& log_;
  MessageHandler handler_;

  bool connected_ = false;
  bool serviceStarted_ = false;
  bool clientAcquired_ = false;
  bool certReady_ = false;

  struct RxState {
    bool receiving = false;
    bool expectingTopic = false;
    bool expectingPayload = false;
    int topicLen = 0;
    int payloadLen = 0;
    String topic;
    String payload;
  } rx_;
  String lineBuf_;
};

/// Identificador MQTT único por placa: "ESP32-A7670E-<MAC>".
String deviceClientId();
