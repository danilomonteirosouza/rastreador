#include "output_bank.h"

#include "../../core/utils/json_field.h"

namespace {

constexpr size_t kMaxOutputs = 8;

String jsonText(const String& value) {
  String out;
  for (unsigned int i = 0; i < value.length(); i++) {
    char c = value[i];
    if (c == '"' || c == '\\') out += '\\';
    if (static_cast<unsigned char>(c) >= 0x20) out += c;
  }
  return out;
}

}  // namespace

void OutputBank::begin() {
  std::vector<OutputSpec> defaults(2);
  defaults[0].name = "LED";
  defaults[0].pin = 33;
  defaults[0].activeLow = true;
  defaults[0].onCommand = "ligarLed";
  defaults[0].offCommand = "desligarLed";
  defaults[1].name = "Motor";
  defaults[1].pin = 17;
  defaults[1].onCommand = "ligarMotor";
  defaults[1].offCommand = "desligarMotor";
  apply(defaults);
}

void OutputBank::handleConfig(const String& payload) {
  if (payload.length() == 0) return;  // retained list cleared: keep the current one
  std::vector<OutputSpec> next;
  int start = payload.indexOf('[');
  int pos = start < 0 ? -1 : start;
  while (pos >= 0 && next.size() < kMaxOutputs) {
    int open = payload.indexOf('{', pos);
    if (open < 0) break;
    int close = payload.indexOf('}', open);
    if (close < 0) break;
    String obj = payload.substring(open, close + 1);
    pos = close + 1;

    OutputSpec o;
    double number = 0;
    String text;
    if (!json::readString(obj, "name", o.name) || !json::readNumber(obj, "pin", number)) continue;
    o.pin = static_cast<uint8_t>(number);
    if (!port_.isAllowed(o.pin)) {
      log_.warn("Output '" + o.name + "' refused: GPIO " + String(o.pin) + " is not free on this board");
      continue;
    }
    o.activeLow = obj.indexOf("\"low\":true") >= 0;
    if (json::readString(obj, "on", text)) o.onCommand = text;
    if (json::readString(obj, "off", text)) o.offCommand = text;
    if (json::readNumber(obj, "pulse_s", number) && number > 0) o.pulseSeconds = static_cast<uint32_t>(number);
    if (o.onCommand.length() == 0) o.onCommand = "ligar" + o.name;
    if (o.offCommand.length() == 0) o.offCommand = "desligar" + o.name;
    next.push_back(o);
  }
  apply(next);
}

void OutputBank::apply(std::vector<OutputSpec> next) {
  for (auto& o : outputs_) port_.write(o.pin, o.activeLow);  // old outputs: inactive
  outputs_ = next;
  for (auto& o : outputs_) {
    port_.configure(o.pin);
    o.on = false;
    o.offAt = 0;
    port_.write(o.pin, o.activeLow);  // inactive level
  }
  String names;
  for (const auto& o : outputs_) names += (names.length() ? ", " : "") + o.name + " (GPIO " + String(o.pin) + ")";
  log_.ok("Outputs: " + (names.length() ? names : String("none")));
  publishState();
}

void OutputBank::set(OutputSpec& o, bool on, uint32_t pulseSeconds) {
  o.on = on;
  o.offAt = on && pulseSeconds ? millis() + pulseSeconds * 1000UL : 0;
  port_.write(o.pin, on != o.activeLow);
  log_.ok("Output " + o.name + (on ? " ON" : " OFF") + (o.offAt ? " for " + String(pulseSeconds) + " s" : ""));
  publishState();
}

bool OutputBank::handleCommand(const String& command, String& detail) {
  for (auto& o : outputs_) {
    if (command == o.offCommand) {
      set(o, false, 0);
      detail = o.name + " off";
      return true;
    }
    if (command == o.onCommand || command.startsWith(o.onCommand + ":")) {
      uint32_t pulse = o.pulseSeconds;
      if (command.length() > o.onCommand.length() + 1) pulse = command.substring(o.onCommand.length() + 1).toInt();
      set(o, true, pulse);
      detail = o.name + " on" + (pulse ? " for " + String(pulse) + " s" : "");
      return true;
    }
  }
  return false;
}

void OutputBank::loop() {
  for (auto& o : outputs_) {
    if (o.on && o.offAt && static_cast<long>(millis() - o.offAt) >= 0) set(o, false, 0);
  }
}

String OutputBank::stateJson() const {
  String s = "{";
  for (size_t i = 0; i < outputs_.size(); i++) {
    s += (i ? "," : "") + String("\"") + jsonText(outputs_[i].name) + "\":" + (outputs_[i].on ? "true" : "false");
  }
  return s + "}";
}

String OutputBank::specJson() const {
  String s = "{\"allowed_pins\":" + port_.allowedJson() + ",\"outputs\":[";
  for (size_t i = 0; i < outputs_.size(); i++) {
    const auto& o = outputs_[i];
    s += (i ? "," : "") + String("{\"name\":\"") + jsonText(o.name) + "\",\"pin\":" + String(o.pin) + ",\"on\":" +
         (o.on ? "true" : "false") + "}";
  }
  return s + "]}";
}

void OutputBank::publishState() {
  if (!publishState_) return;
  publishState_(topics_.io, stateJson());
  publishState_(topics_.ports, portsJson());
}

String OutputBank::portsJson() const {
  String freePins, used;
  String allowed = port_.allowedJson();  // "[17,18,...]"
  int pos = 1;
  while (pos < static_cast<int>(allowed.length())) {
    int comma = allowed.indexOf(',', pos);
    if (comma < 0) comma = allowed.length() - 1;
    int pin = allowed.substring(pos, comma).toInt();
    pos = comma + 1;
    bool taken = false;
    for (const auto& o : outputs_) taken = taken || o.pin == pin;
    if (!taken) freePins += (freePins.length() ? "," : "") + String(pin);
  }
  for (size_t i = 0; i < outputs_.size(); i++) {
    const auto& o = outputs_[i];
    used += (i ? "," : "") + String("{\"pin\":") + String(o.pin) + ",\"name\":\"" + jsonText(o.name) + "\",\"on\":" +
            (o.on ? "true" : "false") + ",\"low\":" + (o.activeLow ? "true" : "false") + ",\"on_cmd\":\"" +
            jsonText(o.onCommand) + "\",\"off_cmd\":\"" + jsonText(o.offCommand) + "\",\"pulse_s\":" +
            String(o.pulseSeconds) + "}";
  }
  return "{\"free\":[" + freePins + "],\"used\":[" + used + "],\"reserved\":" + port_.reservedJson() + "}";
}
