#include "logger.h"

void SerialLogger::step(const String& msg) {
  out_.println();
  out_.println(nowTag() + "================ " + msg + " ================");
}
