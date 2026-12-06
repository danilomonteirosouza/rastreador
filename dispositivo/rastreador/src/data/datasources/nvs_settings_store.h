// Device settings in the ESP32 flash (NVS, namespace "bovitrace").
#pragma once

#include <Preferences.h>

#include "../../domain/repositories/i_settings_store.h"

class NvsSettingsStore : public ISettingsStore {
 public:
  bool load(DeviceSettings& out) override {
    Preferences p;
    if (!p.begin("bovitrace", true)) return false;
    bool saved = p.isKey("ver");
    if (saved) {
      out.mqttHost = p.getString("mHost", out.mqttHost);
      out.mqttPort = p.getUShort("mPort", out.mqttPort);
      out.mqttUser = p.getString("mUser", out.mqttUser);
      out.mqttPass = p.getString("mPass", out.mqttPass);
      out.mqttTls = p.getBool("mTls", out.mqttTls);
      out.mqttCa = p.getString("mCa", out.mqttCa);
      out.wifiSsid = p.getString("wSsid", out.wifiSsid);
      out.wifiPass = p.getString("wPass", out.wifiPass);
      out.apn = p.getString("apn", out.apn);
      out.apnUser = p.getString("apnU", out.apnUser);
      out.apnPass = p.getString("apnP", out.apnPass);
      out.version = p.getUInt("ver", 0);
      out.failedVersion = p.getUInt("fver", 0);
    }
    p.end();
    return saved;
  }

  bool save(const DeviceSettings& s) override {
    Preferences p;
    if (!p.begin("bovitrace", false)) return false;
    p.putString("mHost", s.mqttHost);
    p.putUShort("mPort", s.mqttPort);
    p.putString("mUser", s.mqttUser);
    p.putString("mPass", s.mqttPass);
    p.putBool("mTls", s.mqttTls);
    p.putString("mCa", s.mqttCa);
    p.putString("wSsid", s.wifiSsid);
    p.putString("wPass", s.wifiPass);
    p.putString("apn", s.apn);
    p.putString("apnU", s.apnUser);
    p.putString("apnP", s.apnPass);
    p.putUInt("ver", s.version);
    p.putUInt("fver", s.failedVersion);
    p.end();
    return true;
  }
};
