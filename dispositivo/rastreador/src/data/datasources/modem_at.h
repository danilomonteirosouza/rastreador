// AT channel of the SIMCom A7670E modem: powers the modem on, syncs the
// serial port and sends commands waiting for answers. Also exposes TinyGSM
// for the high-level network operations.
#pragma once

#include "../../core/platform/board.h"

#include <TinyGsmClient.h>

#include <functional>

#include "../../core/logging/logger.h"

class ModemAt {
 public:
  /// [at] is the modem hardware serial; [gsmStream] is the stream used by
  /// TinyGSM (the serial itself or a StreamDebugger that mirrors the traffic).
  ModemAt(HardwareSerial& at, Stream& gsmStream, ILogger& log) : at_(at), gsm_(gsmStream), log_(log) {}

  /// Runs while waiting for the modem (keeps the Wi-Fi MQTT session alive).
  void setIdleHook(std::function<void()> hook) { idleHook_ = hook; }
  /// Receives every byte read while sending AT commands (flushed data and
  /// answers), so unsolicited messages (e.g. MQTT receptions) are never lost.
  void setUrcSink(std::function<void(const String&)> sink) { urcSink_ = sink; }

  /// Configures the modem control pins.
  void setupPins();

  /// Reset + PWRKEY + baud rate sync. `false` if the modem did not answer.
  bool powerOn();

  void flush();
  bool waitFor(String& resp, uint32_t timeoutMs, const String& needle1, const String& needle2 = "");
  bool sendExpect(const String& cmd, const String& expect1, uint32_t timeoutMs, String* fullResp = nullptr,
                  const String& expect2 = "") {
    return sendExpectLogged(cmd, cmd, expect1, timeoutMs, fullResp, expect2);
  }
  bool sendOk(const String& cmd, uint32_t timeoutMs = 5000, String* fullResp = nullptr) {
    return sendExpect(cmd, "OK", timeoutMs, fullResp, "ERROR");
  }
  /// Same as [sendOk] but logs [shownCmd] (e.g. a command with a masked password).
  bool sendOkMasked(const String& cmd, const String& shownCmd, uint32_t timeoutMs, String* fullResp = nullptr) {
    return sendExpectLogged(cmd, shownCmd, "OK", timeoutMs, fullResp, "ERROR");
  }
  bool sendPrompt(const String& cmd, uint32_t timeoutMs = 5000, String* fullResp = nullptr) {
    return sendExpect(cmd, ">", timeoutMs, fullResp, "ERROR");
  }
  /// Sends raw data after the ">" prompt and waits for OK/ERROR.
  bool sendRaw(const String& data, uint32_t timeoutMs = 10000, String* fullResp = nullptr);
  /// Writes bytes without waiting for an answer.
  void write(const char* data, size_t len) { at_.write(reinterpret_cast<const uint8_t*>(data), len); }

  /// Appends to [resp] everything that arrived on the serial port (non-blocking).
  void drainInto(String& resp);
  bool available() { return at_.available() > 0; }
  char readChar() { return static_cast<char>(at_.read()); }

  void idle();

  TinyGsm& gsm() { return gsm_; }

 private:
  bool sendExpectLogged(const String& cmd, const String& shownCmd, const String& expect1, uint32_t timeoutMs,
                        String* fullResp, const String& expect2);
  uint32_t autoBaud();

  HardwareSerial& at_;
  TinyGsm gsm_;
  ILogger& log_;
  std::function<void()> idleHook_;
  std::function<void(const String&)> urcSink_;
};

/// Turns an AT answer into a single readable log line.
String flattenAtResponse(String resp);
