// MQTT topics of one device: <root>/<device id>/<channel>.
#pragma once

#include <Arduino.h>

struct DeviceTopics {
  String id;
  String info;    // retained: model and firmware (how the app discovers the board)
  String status;  // retained: online/offline (offline is the broker's last will)
  String pos;     // positions (JSON {"lat":..,"lng":..}); also subscribed (echo/simulation)
  String cmd;     // commands for this device only
  String ack;     // acknowledgments
  String net;     // network report ("statusRede")
  String config;  // retained alert config from the app (name, area, SMS recipient)
  String setup;   // retained network settings from the app (broker, Wi-Fi, APN)
  String outputs; // retained output list from the app (name, GPIO, commands, pulse)
  String io;      // retained state of the outputs ({"Sirene":true})
  String ports;   // retained port map: free, used by outputs, reserved

  void assign(const String& root, const String& deviceId) {
    id = deviceId;
    String base = root + "/" + deviceId + "/";
    info = base + "info";
    status = base + "status";
    pos = base + "pos";
    cmd = base + "cmd";
    ack = base + "ack";
    net = base + "net";
    config = base + "config";
    setup = base + "setup";
    outputs = base + "outputs";
    io = base + "io";
    ports = base + "ports";
  }

  /// Last 4 characters, used to tell boards apart in texts (e.g. "2ec8").
  String shortId() const { return id.length() > 4 ? id.substring(id.length() - 4) : id; }
};
