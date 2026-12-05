// Canal AT do modem SIMCom A7670E: liga o modem, sincroniza a serial e envia
// comandos aguardando respostas. Também expõe o TinyGSM para as operações de
// rede de alto nível.
#pragma once

#include "../platform/board.h"

#include <TinyGsmClient.h>

#include <functional>

#include "../core/logger.h"

class ModemAt {
 public:
  /// [at] é a serial física do modem; [gsmStream] é a stream usada pelo TinyGSM
  /// (a própria serial ou um StreamDebugger que espelha o tráfego no monitor).
  ModemAt(HardwareSerial& at, Stream& gsmStream, ILogger& log) : at_(at), gsm_(gsmStream), log_(log) {}

  /// Executado enquanto se espera o modem (mantém o MQTT do Wi-Fi vivo).
  void setIdleHook(std::function<void()> hook) { idleHook_ = hook; }

  /// Configura os pinos de controle do modem.
  void setupPins();

  /// Reset + PWRKEY + sincronização de baud rate. `false` se o modem não respondeu.
  bool powerOn();

  void flush();
  bool waitFor(String& resp, uint32_t timeoutMs, const String& needle1, const String& needle2 = "");
  bool sendExpect(const String& cmd, const String& expect1, uint32_t timeoutMs, String* fullResp = nullptr,
                  const String& expect2 = "") {
    return sendExpectLogged(cmd, cmd, expect1, timeoutMs, fullResp, expect2);
  }
  /// Igual a [sendOk], mas registra [shownCmd] no log (ex.: comando com senha mascarada).
  bool sendOkMasked(const String& cmd, const String& shownCmd, uint32_t timeoutMs, String* fullResp = nullptr) {
    return sendExpectLogged(cmd, shownCmd, "OK", timeoutMs, fullResp, "ERROR");
  }
  bool sendOk(const String& cmd, uint32_t timeoutMs = 5000, String* fullResp = nullptr) {
    return sendExpect(cmd, "OK", timeoutMs, fullResp, "ERROR");
  }
  bool sendPrompt(const String& cmd, uint32_t timeoutMs = 5000, String* fullResp = nullptr) {
    return sendExpect(cmd, ">", timeoutMs, fullResp, "ERROR");
  }
  /// Envia dados brutos depois do prompt ">" e aguarda OK/ERROR.
  bool sendRaw(const String& data, uint32_t timeoutMs = 10000, String* fullResp = nullptr);
  /// Envia bytes sem aguardar resposta.
  void write(const char* data, size_t len) { at_.write(reinterpret_cast<const uint8_t*>(data), len); }

  /// Acrescenta a [resp] tudo o que chegou da serial (sem bloquear).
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
};

/// Converte resposta AT para uma linha legível no log.
String flattenAtResponse(String resp);
