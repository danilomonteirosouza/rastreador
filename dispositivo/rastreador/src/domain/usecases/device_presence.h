// Use case: how the device presents itself on the broker.
//
// On every connection it publishes, retained, its info (model, firmware) and
// "online"; the broker publishes "offline" when the connection drops (last
// will). It subscribes to its own command, config and position topics.
#pragma once

#include "../../core/config/app_config.h"
#include "../entities/device_topics.h"
#include "../entities/mqtt_session.h"
#include "../entities/network_state.h"

class DevicePresence {
 public:
  DevicePresence(const DeviceTopics& topics, NetworkState& state, const char* model)
      : topics_(topics), state_(state), model_(model) {}

  /// Extra messages published on every connection (e.g. the output state).
  void setExtraOnConnect(std::function<std::vector<MqttPublication>()> f) { extraOnConnect_ = f; }

  MqttSession session() const {
    MqttSession s;
    s.clientId = String(cfg::kClientIdPrefix) + topics_.id;
    s.willTopic = topics_.status;
    s.willPayload = "{\"online\":false,\"id\":\"" + topics_.id + "\"}";
    s.onConnect.push_back({topics_.info,
                           "{\"id\":\"" + topics_.id + "\",\"model\":\"" + String(model_) + "\",\"fw\":\"" +
                               String(cfg::kFirmwareVersion) + "\"}",
                           true});
    s.onConnect.push_back({topics_.status,
                           "{\"online\":true,\"id\":\"" + topics_.id + "\",\"net\":\"" + String(state_.shortName()) +
                               "\",\"fw\":\"" + String(cfg::kFirmwareVersion) + "\"}",
                           true});
    if (extraOnConnect_) {
      for (const auto& p : extraOnConnect_()) s.onConnect.push_back(p);
    }
    s.subscriptions = {topics_.cmd, topics_.config, topics_.setup, topics_.outputs, topics_.pos};
    return s;
  }

 private:
  const DeviceTopics& topics_;
  NetworkState& state_;
  const char* model_;
  std::function<std::vector<MqttPublication>()> extraOnConnect_;
};
