#include "connectivity_manager.h"

#include "../../core/config/app_config.h"

// ---------------------------------------------------------------- MQTT

void ConnectivityManager::serviceTransport() {
  if (!state_.systemReady) return;
  if (state_.usingWifi && wifiMqtt_.isConnected()) wifiMqtt_.loop();
}

bool ConnectivityManager::mqttConnected() {
  if (state_.usingGsm) return cellularMqtt_.isConnected();
  if (state_.usingWifi) return wifiMqtt_.isConnected();
  return false;
}

void ConnectivityManager::prepareClients() {
  if (state_.usingWifi) {
    wifiMqtt_.prepare();
  } else if (state_.usingGsm) {
    cellularMqtt_.prepare();
  } else {
    log_.warn("No active network interface for the MQTT client");
  }
}

bool ConnectivityManager::connectMqtt() {
  if (state_.usingGsm) return cellularMqtt_.connect();
  if (state_.usingWifi) return wifiMqtt_.connect();
  return false;
}

void ConnectivityManager::ensureMqtt() {
  if (!state_.systemReady) return;
  if (mqttConnected()) return;
  if (priority_.isActive()) return;

  if (millis() - lastMqttReconnect_ < cfg::kMqttReconnectIntervalMs) return;
  lastMqttReconnect_ = millis();

  log_.warn("MQTT disconnected. Reconnecting.");
  prepareClients();
  connectMqtt();
}

void ConnectivityManager::restartMqtt() {
  log_.warn("Restarting the MQTT session with the current settings");
  cellularMqtt_.stop();
  wifiMqtt_.stop();
  lastMqttReconnect_ = 0;
}

void ConnectivityManager::restartWifi() {
  if (!state_.usingWifi) return;
  log_.warn("Reconnecting the Wi-Fi with the current settings");
  wifiMqtt_.stop();
  wifi_.disconnect();
  if (!wifi_.connect()) log_.err("Wi-Fi did not connect with the current settings");
  lastMqttReconnect_ = 0;
}

bool ConnectivityManager::publish(const String& topic, const String& payload, bool retained) {
  if (state_.usingGsm && cellularMqtt_.isConnected()) return cellularMqtt_.publish(topic, payload, retained);
  if (state_.usingWifi && wifiMqtt_.isConnected()) return wifiMqtt_.publish(topic, payload, retained);
  log_.err("No MQTT client available to publish");
  return false;
}

// ---------------------------------------------------------------- boot

bool ConnectivityManager::connectInternetWithFallback() {
  if (priority_.isActive()) {
    log_.warn("Connectivity paused by MQTT priority");
    return false;
  }

  log_.step("CONNECTIVITY");

  if (sim_.isReady()) {
    if (cellular_.connect()) {
      log_.ok("Internet up over 4G");
      return true;
    }
  } else {
    log_.warn("SIM not available at boot. Skipping 4G, going to Wi-Fi.");
  }

  if (priority_.isActive()) {
    log_.warn("4G -> Wi-Fi switch paused by MQTT priority");
    return false;
  }

  log_.warn("4G unavailable. Trying Wi-Fi.");
  if (wifi_.connect()) {
    log_.ok("Internet up over Wi-Fi");
    return true;
  }

  log_.err("No internet over 4G or Wi-Fi");
  return false;
}

bool ConnectivityManager::bootConnect() {
  if (!sim_.waitForReady(cfg::kBootSimWaitMs)) {
    log_.warn("SIM not available at boot. Skipping 4G, going straight to Wi-Fi.");
    if (!wifi_.connect()) {
      log_.err("Stopping setup: Wi-Fi failed and there is no SIM");
      return false;
    }
    state_.useWifi();
  } else {
    log_.ok("SIM detected. Normal flow: 4G -> Wi-Fi fallback");
    cellular_.logDiagnostics();
    if (!connectInternetWithFallback()) {
      log_.err("Stopping setup: no internet");
      return false;
    }
  }

  prepareClients();

  if (!connectMqtt()) {
    log_.err("Stopping setup: MQTT failed");
    return false;
  }
  state_.systemReady = true;
  return true;
}

// ---------------------------------------------------------------- failover

bool ConnectivityManager::switchToWifi() {
  if (priority_.isActive()) {
    log_.warn("Switch to Wi-Fi paused by MQTT priority");
    return false;
  }

  log_.step("SWITCH TO WIFI");
  cellularMqtt_.stop();
  cellular_.disconnect();

  if (wifi_.connect()) {
    log_.ok("Switched to Wi-Fi");
    prepareClients();
    wifiMqtt_.connect();
    return true;
  }

  log_.err("Switch to Wi-Fi failed");
  return false;
}

bool ConnectivityManager::switchToCellular() {
  if (priority_.isActive()) {
    log_.warn("Switch to 4G paused by MQTT priority");
    return false;
  }

  log_.step("SWITCH TO 4G");
  wifiMqtt_.stop();
  wifi_.disconnect();

  if (cellular_.connect()) {
    log_.ok("Switched to 4G");
    prepareClients();
    cellularMqtt_.connect();
    return true;
  }

  log_.err("Switch to 4G failed");
  return false;
}

void ConnectivityManager::superviseCellular() {
  if (sim_.detectConfirmedRemoval()) {
    log_.err("SIM removed at runtime -> switching to Wi-Fi");
    switchToWifi();
    return;
  }

  if (cellular_.isHealthy()) {
    log_.ok("4G link healthy. Staying on 4G.");
    return;
  }

  log_.warn("4G link degraded or lost");
  if (millis() - lastCellularRecovery_ < cfg::kCellularRecoveryIntervalMs) return;
  lastCellularRecovery_ = millis();

  if (!sim_.isReady()) {
    log_.warn("4G will not be recovered now because the SIM is not ready");
    if (switchToWifi()) {
      log_.ok("Failover to Wi-Fi done after SIM failure");
      return;
    }
    log_.err("No network available after losing the SIM");
    return;
  }

  log_.warn("Trying to recover the same 4G connection");
  if (cellular_.connect()) {
    log_.ok("4G recovered");
    prepareClients();
    cellularMqtt_.connect();
    return;
  }

  if (priority_.isActive()) return;

  log_.warn("4G did not come back. Trying Wi-Fi");
  if (switchToWifi()) {
    log_.ok("Failover to Wi-Fi done");
    return;
  }
  log_.err("No network available after 4G dropped");
}

void ConnectivityManager::superviseWifi() {
  if (wifi_.isHealthy()) {
    log_.ok("Wi-Fi link healthy. Staying on Wi-Fi.");

    if (millis() - lastCellularReturn_ >= cfg::kCellularReturnIntervalMs) {
      lastCellularReturn_ = millis();
      if (sim_.detectConfirmedReady()) {
        log_.info("SIM came back while on Wi-Fi. Trying to return to 4G.");
        if (switchToCellular()) {
          log_.ok("Automatic return to 4G done");
          return;
        }
        log_.warn("SIM is back, but returning to 4G failed. Staying on Wi-Fi.");
      }
    }
    return;
  }

  log_.warn("Wi-Fi link degraded or lost");
  if (millis() - lastWifiRecovery_ < cfg::kWifiRecoveryIntervalMs) return;
  lastWifiRecovery_ = millis();

  log_.warn("Trying to recover the same Wi-Fi connection");
  if (wifi_.connect()) {
    log_.ok("Wi-Fi recovered");
    prepareClients();
    wifiMqtt_.connect();
    return;
  }

  if (priority_.isActive()) return;

  if (sim_.isReady()) {
    log_.warn("Wi-Fi did not come back. Trying 4G");
    if (switchToCellular()) {
      log_.ok("Failover to 4G done");
      return;
    }
  } else {
    log_.warn("Wi-Fi dropped and the SIM is not available for 4G");
  }
  log_.err("No network available after Wi-Fi dropped");
}

void ConnectivityManager::superviseNoInterface() {
  log_.warn("No active interface. Trying to restore connectivity");

  if (sim_.isReady()) {
    if (switchToCellular()) {
      log_.ok("Connectivity restored over 4G");
      return;
    }
  } else {
    log_.warn("No ready SIM to try 4G right now");
  }

  if (switchToWifi()) {
    log_.ok("Connectivity restored over Wi-Fi");
    return;
  }
  log_.err("Still no connectivity");
}

void ConnectivityManager::supervise() {
  if (!state_.systemReady) return;
  if (priority_.isActive()) {
    log_.info("Network supervision paused by MQTT priority");
    return;
  }
  if (millis() - lastNetworkCheck_ < cfg::kNetworkCheckIntervalMs) return;
  lastNetworkCheck_ = millis();

  log_.step("NETWORK SUPERVISION");
  log_.info("Current interface -> " + String(state_.displayName()));

  if (state_.usingGsm) superviseCellular();
  else if (state_.usingWifi) superviseWifi();
  else superviseNoInterface();
}
