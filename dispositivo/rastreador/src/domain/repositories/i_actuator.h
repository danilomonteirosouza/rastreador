// Contract: outputs driven by remote commands.
#pragma once

class IActuator {
 public:
  virtual ~IActuator() = default;
  virtual void motorOn() = 0;
  virtual void motorOff() = 0;
  virtual void ledOn() = 0;
  virtual void ledOff() = 0;
};
