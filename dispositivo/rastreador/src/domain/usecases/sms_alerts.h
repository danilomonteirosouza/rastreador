// Use case: SMS alerts sent by the device itself.
//
// The app publishes (retained) on rastreador/<id>/config the animal name, its
// area and the SMS recipients (team phone + supervision, up to 4):
// {"name":"Mimosa","area":"Pasto 1","sms_to":["5581...","5581..."],"fence":{"lat":..,"lng":..,"radius_m":..}}
// (a single string in "sms_to" is accepted too).
// Nothing is stored in flash: the broker hands the retained config over on
// every connection. With recipients set, the device sends an SMS to each of them:
//   - once per boot, when 4G comes up;
//   - when a GPS position falls outside the geofence (re-armed when it returns);
//   - on request of the app (test): command "testeSms" on rastreador/<id>/cmd.
#pragma once

#include <Arduino.h>

#include <functional>

#include "../../core/logging/logger.h"
#include "../entities/alert_config.h"
#include "../entities/device_topics.h"
#include "../entities/geo_position.h"
#include "../entities/network_state.h"
#include "../repositories/i_network_link.h"
#include "../repositories/i_sms_sender.h"

class SmsAlerts {
 public:
  using Publisher = std::function<bool(const String& topic, const String& payload)>;

  SmsAlerts(ISmsSender& sms, INetworkLink& cellular, NetworkState& state, const DeviceTopics& topics, ILogger& log)
      : sms_(sms), cellular_(cellular), state_(state), topics_(topics), log_(log) {}

  void setPublisher(Publisher publisher) { publish_ = publisher; }

  /// Alert config from the app (rastreador/<id>/config).
  void handleConfig(const String& payload);

  /// Test SMS requested by the app (command "testeSms"). Only queues the SMS:
  /// sending happens in [loop], never inside the MQTT callback.
  void requestTest();

  /// SMS with the settings now in effect (network change from the app).
  void notifySettings(const String& text);

  /// Checks a new GPS position against the geofence.
  void onPosition(const GeoPosition& position);

  /// Sends what is pending (call from the main loop).
  void loop();

  /// Summary for the network report ("statusRede").
  String statusJson() const;

  /// Plain ASCII, single line, up to 160 characters.
  static String toSmsText(const String& text);

 private:
  struct Pending {
    bool active = false;
    String text;
    String reason;  // ACK detail on success
    uint32_t sentMask = 0;  // recipients (by index) that already received it
    int tries = 0;
    unsigned long nextTryAt = 0;
  };

  void queue(Pending& slot, const String& text, const String& reason);
  void trySend(Pending& slot);
  void ack(const String& status, const String& detail);
  /// "Mimosa" (or "rastreador 2ec8" while the app has not named it).
  String animal() const;

  ISmsSender& sms_;
  INetworkLink& cellular_;
  NetworkState& state_;
  const DeviceTopics& topics_;
  ILogger& log_;
  Publisher publish_;

  AlertConfig config_;
  bool outside_ = false;            // last position was outside the fence
  bool connectNoticeSent_ = false;  // "connected over 4G" SMS, once per boot
  bool configured_ = false;         // first config after boot received (no SMS for it)
  Pending fenceAlert_;
  Pending testMessage_;
  Pending connectNotice_;
  Pending settingsNotice_;
};
