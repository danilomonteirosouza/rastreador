// Use case: SMS alerts sent by the device itself.
//
// The app publishes (retained) on rastreador/config the SMS recipient and the
// geofence: {"sms_to":"5581...","fence":{"lat":..,"lng":..,"radius_m":..}}.
// Nothing is stored in flash: the broker hands the retained config over on
// every connection. With a recipient set, the device sends an SMS:
//   - once per boot, when 4G comes up;
//   - when a GPS position falls outside the geofence (re-armed when it returns);
//   - on request of the app (test), on rastreador/sms: {"text":"..."}.
#pragma once

#include <Arduino.h>

#include <functional>

#include "../../core/logging/logger.h"
#include "../entities/alert_config.h"
#include "../entities/geo_position.h"
#include "../entities/network_state.h"
#include "../repositories/i_network_link.h"
#include "../repositories/i_sms_sender.h"

class SmsAlerts {
 public:
  using Publisher = std::function<bool(const String& topic, const String& payload)>;

  SmsAlerts(ISmsSender& sms, INetworkLink& cellular, NetworkState& state, ILogger& log)
      : sms_(sms), cellular_(cellular), state_(state), log_(log) {}

  void setPublisher(Publisher publisher) { publish_ = publisher; }

  /// Handles rastreador/config and rastreador/sms; `false` for other topics.
  /// Only queues work: SMS are sent from [loop] (never inside the MQTT callback).
  bool handleMessage(const String& topic, const String& payload);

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
    int tries = 0;
    unsigned long nextTryAt = 0;
  };

  void queue(Pending& slot, const String& text, const String& reason);
  void trySend(Pending& slot);
  void ack(const String& status, const String& detail);

  ISmsSender& sms_;
  INetworkLink& cellular_;
  NetworkState& state_;
  ILogger& log_;
  Publisher publish_;

  AlertConfig config_;
  bool outside_ = false;            // last position was outside the fence
  bool connectNoticeSent_ = false;  // "connected over 4G" SMS, once per boot
  Pending fenceAlert_;
  Pending testMessage_;
  Pending connectNotice_;
};
