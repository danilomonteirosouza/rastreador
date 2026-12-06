// GPIO outputs of the LilyGO T-Call A7670 V1.0. Only free pins may be driven:
// the modem (25, 26, 27, 4, 14, 13), the board LED/strapping pins (0, 2, 5,
// 12, 15) and the inputs-only pins (34-39) are refused.
#pragma once

#include "../../domain/repositories/i_output_port.h"

class GpioOutputPort : public IOutputPort {
 public:
  bool isAllowed(uint8_t pin) const override {
    for (uint8_t p : kAllowed) {
      if (p == pin) return true;
    }
    return false;
  }

  void configure(uint8_t pin) override {
    if (isAllowed(pin)) pinMode(pin, OUTPUT);
  }

  void write(uint8_t pin, bool high) override {
    if (isAllowed(pin)) digitalWrite(pin, high ? HIGH : LOW);
  }

  String reservedJson() const override {
    return "[{\"pin\":0,\"use\":\"boot\"},{\"pin\":2,\"use\":\"boot\"},{\"pin\":4,\"use\":\"modem PWRKEY\"},"
           "{\"pin\":5,\"use\":\"boot\"},{\"pin\":12,\"use\":\"board LED/boot\"},{\"pin\":13,\"use\":\"modem RING\"},"
           "{\"pin\":14,\"use\":\"modem DTR\"},{\"pin\":15,\"use\":\"boot\"},{\"pin\":25,\"use\":\"modem RX\"},"
           "{\"pin\":26,\"use\":\"modem TX\"},{\"pin\":27,\"use\":\"modem reset\"}]";
  }

  String allowedJson() const override {
    String s = "[";
    for (size_t i = 0; i < sizeof(kAllowed); i++) s += (i ? "," : "") + String(kAllowed[i]);
    return s + "]";
  }

 private:
  static constexpr uint8_t kAllowed[] = {17, 18, 19, 21, 22, 23, 32, 33};
};
