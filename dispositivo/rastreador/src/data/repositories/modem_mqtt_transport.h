// Native MQTT(S) client of the A7670E modem (AT+CMQTT* commands), used over 4G.
#pragma once

#include "../../core/logging/logger.h"
#include "../../core/utils/priority_window.h"
#include "../../domain/entities/device_settings.h"
#include "../../domain/entities/network_state.h"
#include "../../domain/repositories/i_message_transport.h"
#include "../datasources/modem_at.h"

class ModemMqttTransport : public IMessageTransport {
 public:
  ModemMqttTransport(ModemAt& modem, const DeviceSettings& settings, NetworkState& state, PriorityWindow& priority,
                     ILogger& log)
      : modem_(modem), settings_(settings), state_(state), priority_(priority), log_(log) {}

  void prepare() override;
  /// Up to 5 attempts: TLS, service, client, CONNECT; then publishes the hello
  /// message and subscribes to the command topic.
  bool connect() override;
  bool isConnected() override { return connected_; }
  bool publish(const String& topic, const String& payload, bool retained) override {
    return publish(topic, payload, 1, 60, retained);
  }
  void setSessionProvider(SessionProvider provider) override { session_ = provider; }
  void stop() override;
  /// Reads unsolicited modem lines (received messages, disconnection).
  void loop() override;
  void setMessageHandler(MessageHandler handler) override { handler_ = handler; }
  /// Bytes the modem channel read on its own (see ModemAt::setUrcSink).
  void feed(const String& chunk);

  bool publish(const String& topic, const String& payload, int qos, int timeoutSec, bool retained);
  bool subscribe(const String& topic, int qos = 1);

 private:
  bool hasCertificate(const String& filename);
  bool uploadCertificate(const String& filename, const char* pem);
  bool ensureRootCertificate();
  /// Modem file of the certificate in use (a root of the bundle or the one from the app).
  String caFile() const;
  /// After a failed connection: the next root of the bundle (the one that
  /// works is kept for the next connections).
  void tryNextRootCertificate();
  int connectAttempts();
  bool configureTls();
  bool startService();
  bool acquireClient(const String& clientId);
  bool connectBroker(const MqttSession& session);
  bool setLastWill(const MqttSession& session);
  /// Waits for "+<urc>: 0,0" (success) or "+<urc>: 0,<error>".
  bool waitResult(String& resp, const String& urc, uint32_t timeoutMs, const String& okLog);
  void processLine(const String& raw);
  void feedChar(char c);
  void deliverQueued();

  ModemAt& modem_;
  NetworkState& state_;
  PriorityWindow& priority_;
  ILogger& log_;
  MessageHandler handler_;
  SessionProvider session_;
  const DeviceSettings& settings_;

  // Received messages wait here and are handed to [handler_] from loop(), so a
  // handler that sends AT commands never runs inside the line parser.
  static constexpr int kQueueSize = 8;
  String queueTopic_[kQueueSize];
  String queuePayload_[kQueueSize];
  int queueHead_ = 0;
  int queueCount_ = 0;
  bool delivering_ = false;

  bool connected_ = false;
  bool serviceStarted_ = false;
  bool clientAcquired_ = false;
  bool bundleReady_ = false;
  int bundleCount_ = 0;
  int caIndex_ = 0;
  String uploadedCustomCa_;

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

