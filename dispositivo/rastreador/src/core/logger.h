// Contrato de log (Dependency Inversion) e implementação pela Serial.
#pragma once

#include <Arduino.h>

class ILogger {
 public:
  virtual ~ILogger() = default;
  virtual void info(const String& msg) = 0;
  virtual void ok(const String& msg) = 0;
  virtual void warn(const String& msg) = 0;
  virtual void err(const String& msg) = 0;
  /// Cabeçalho de etapa: "==== TITULO ====".
  virtual void step(const String& msg) = 0;
  /// Linha com etiqueta própria (ex.: "[MQTT]").
  virtual void tagged(const String& tag, const String& msg) = 0;
  /// Indicador de progresso sem quebra de linha (ex.: ".").
  virtual void progress(const String& mark) = 0;
  virtual void endProgress() = 0;
};

/// Log na porta serial com carimbo de tempo desde o boot: "[1234 ms] [INFO] ...".
class SerialLogger : public ILogger {
 public:
  explicit SerialLogger(Print& out) : out_(out) {}

  void info(const String& msg) override { line("[INFO] ", msg); }
  void ok(const String& msg) override { line("[OK] ", msg); }
  void warn(const String& msg) override { line("[WARN] ", msg); }
  void err(const String& msg) override { line("[ERRO] ", msg); }
  void step(const String& msg) override;
  void tagged(const String& tag, const String& msg) override { line(tag + " ", msg); }
  void progress(const String& mark) override { out_.print(mark); }
  void endProgress() override { out_.println(); }

 private:
  static String nowTag() { return "[" + String(millis()) + " ms] "; }
  void line(const String& level, const String& msg) { out_.println(nowTag() + level + msg); }

  Print& out_;
};
