// Use case: outputs configured from the app, per board.
//
// The app publishes (retained) on rastreador/<id>/outputs:
//   {"outputs":[{"name":"Sirene","pin":33,"low":true,"on":"ligarSirene","off":"desligarSirene","pulse_s":10}]}
// Commands arrive on rastreador/<id>/cmd: "ligarSirene", "desligarSirene" or
// "ligarSirene:15" (on for 15 s). The state of every output is published
// (retained) on rastreador/<id>/io, e.g. {"Sirene":true}. Every output starts
// off; until the app sends a list, LED (33) and Motor (17) are the defaults.
#pragma once

#include <Arduino.h>

#include <functional>
#include <vector>

#include "../../core/logging/logger.h"
#include "../entities/device_topics.h"
#include "../entities/output_spec.h"
#include "../repositories/i_output_port.h"

class OutputBank {
 public:
  using Publisher = std::function<bool(const String& topic, const String& payload)>;

  OutputBank(IOutputPort& port, const DeviceTopics& topics, ILogger& log) : port_(port), topics_(topics), log_(log) {}

  /// Retained publisher for the state on rastreador/<id>/io.
  void setStatePublisher(Publisher publisher) { publishState_ = publisher; }

  /// Factory outputs (LED and Motor), all off.
  void begin();
  /// New list from the app (rastreador/<id>/outputs).
  void handleConfig(const String& payload);
  /// `true` when [command] is an on/off command of an output; [detail] says what was done.
  bool handleCommand(const String& command, String& detail);
  /// Automatic off of pulsed outputs.
  void loop();

  /// {"Sirene":true,...}
  String stateJson() const;
  /// [{"name":..,"pin":..,"on":..},...] for the network report.
  String specJson() const;
  void publishState();
  /// {"free":[18,19],"used":[{"pin":33,"name":"Sirene","on":false}],"reserved":[{"pin":26,"use":"modem TX"}]}
  String portsJson() const;

 private:
  void apply(std::vector<OutputSpec> next);
  void set(OutputSpec& o, bool on, uint32_t pulseSeconds);

  IOutputPort& port_;
  const DeviceTopics& topics_;
  ILogger& log_;
  Publisher publishState_;
  std::vector<OutputSpec> outputs_;
};
