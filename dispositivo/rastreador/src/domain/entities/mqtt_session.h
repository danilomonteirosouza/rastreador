// What a transport does around a broker connection: identity, last will,
// messages published right after connecting and topics to subscribe.
#pragma once

#include <Arduino.h>

#include <functional>
#include <vector>

struct MqttPublication {
  String topic;
  String payload;
  bool retained = false;
};

struct MqttSession {
  String clientId;
  String willTopic;    // published by the broker if the device drops (retained when supported)
  String willPayload;
  std::vector<MqttPublication> onConnect;
  std::vector<String> subscriptions;
};

using SessionProvider = std::function<MqttSession()>;
