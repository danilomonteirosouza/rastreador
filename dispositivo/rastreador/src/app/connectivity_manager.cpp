#include "connectivity_manager.h"

#include "../config/app_config.h"

// ---------------------------------------------------------------- MQTT

void ConnectivityManager::serviceTransport() {
  if (!state_.systemReady) return;
  if (state_.usingWifi && wifiMqtt_.isConnected()) wifiMqtt_.loop();
}

bool ConnectivityManager::mqttConnected() {
  if (state_.usingGsm) return modemMqtt_.isConnected();
  if (state_.usingWifi) return wifiMqtt_.isConnected();
  return false;
}

void ConnectivityManager::prepareClients() {
  if (state_.usingWifi) {
    wifiMqtt_.prepare();
  } else if (state_.usingGsm) {
    modemMqtt_.prepare();
  } else {
    log_.warn("Nenhuma interface de rede ativa para o cliente MQTT");
  }
}

bool ConnectivityManager::connectMqtt() {
  if (state_.usingGsm) return modemMqtt_.connect();
  if (state_.usingWifi) return wifiMqtt_.connect();
  return false;
}

void ConnectivityManager::ensureMqtt() {
  if (!state_.systemReady) return;
  if (mqttConnected()) return;
  if (priority_.isActive()) return;

  if (millis() - lastMqttReconnect_ < cfg::kMqttReconnectIntervalMs) return;
  lastMqttReconnect_ = millis();

  log_.warn("MQTT desconectado. Tentando reconectar.");
  prepareClients();
  connectMqtt();
}

bool ConnectivityManager::publish(const String& topic, const String& payload) {
  if (state_.usingGsm && modemMqtt_.isConnected()) return modemMqtt_.publish(topic, payload);
  if (state_.usingWifi && wifiMqtt_.isConnected()) return wifiMqtt_.publish(topic, payload);
  log_.err("Nenhum cliente MQTT disponível para publicação");
  return false;
}

// ---------------------------------------------------------------- boot

bool ConnectivityManager::connectInternetWithFallback() {
  if (priority_.isActive()) {
    log_.warn("Conectividade pausada por prioridade MQTT");
    return false;
  }

  log_.step("CONECTIVIDADE");

  if (sim_.status() == SimMonitor::kReady) {
    if (cellular_.connect()) {
      log_.ok("Internet ativa via 4G");
      return true;
    }
  } else {
    log_.warn("SIM não disponível no boot. Pulando 4G e indo para Wi-Fi.");
  }

  if (priority_.isActive()) {
    log_.warn("Troca 4G -> Wi-Fi pausada por prioridade MQTT");
    return false;
  }

  log_.warn("4G indisponível. Partindo para Wi-Fi.");
  if (wifi_.connect()) {
    log_.ok("Internet ativa via Wi-Fi");
    return true;
  }

  log_.err("Sem internet disponível por 4G e por Wi-Fi");
  return false;
}

bool ConnectivityManager::bootConnect() {
  if (!sim_.waitForReady(cfg::kBootSimWaitMs)) {
    log_.warn("SIM não disponível no boot. Pulando 4G e indo direto para Wi-Fi.");
    if (!wifi_.connect()) {
      log_.err("Encerrando setup por falha no Wi-Fi sem SIM");
      return false;
    }
    state_.useWifi();
  } else {
    log_.ok("SIM detectado. Seguindo fluxo normal 4G -> fallback Wi-Fi");
    cellular_.logSnapshot();
    if (!connectInternetWithFallback()) {
      log_.err("Encerrando setup por falta de internet");
      return false;
    }
  }

  prepareClients();

  if (!connectMqtt()) {
    log_.err("Encerrando setup por falha no MQTT");
    return false;
  }
  state_.systemReady = true;
  return true;
}

// ---------------------------------------------------------------- failover

bool ConnectivityManager::switchToWifi() {
  if (priority_.isActive()) {
    log_.warn("Troca para Wi-Fi pausada por prioridade MQTT");
    return false;
  }

  log_.step("TROCA PARA WIFI");
  modemMqtt_.stop();
  cellular_.disconnect();

  if (wifi_.connect()) {
    log_.ok("Troca para Wi-Fi concluída");
    prepareClients();
    wifiMqtt_.connect();
    return true;
  }

  log_.err("Falha na troca para Wi-Fi");
  return false;
}

bool ConnectivityManager::switchToCellular() {
  if (priority_.isActive()) {
    log_.warn("Troca para 4G pausada por prioridade MQTT");
    return false;
  }

  log_.step("TROCA PARA 4G");
  wifiMqtt_.stop();
  wifi_.disconnect();

  if (cellular_.connect()) {
    log_.ok("Troca para 4G concluída");
    prepareClients();
    modemMqtt_.connect();
    return true;
  }

  log_.err("Falha na troca para 4G");
  return false;
}

void ConnectivityManager::superviseCellular() {
  if (sim_.detectConfirmedRemoval()) {
    log_.err("SIM removido detectado em runtime -> mudando para Wi-Fi");
    switchToWifi();
    return;
  }

  if (cellular_.isHealthy()) {
    log_.ok("Link 4G saudável. Permanecendo no 4G.");
    return;
  }

  log_.warn("Link 4G degradado ou perdido");
  if (millis() - lastCellularRecovery_ < cfg::kCellularRecoveryIntervalMs) return;
  lastCellularRecovery_ = millis();

  if (sim_.status() != SimMonitor::kReady) {
    log_.warn("4G não será recuperado agora porque o SIM não está pronto");
    if (switchToWifi()) {
      log_.ok("Failover para Wi-Fi concluído após falha do SIM");
      return;
    }
    log_.err("Nenhuma rede disponível após perda do SIM");
    return;
  }

  log_.warn("Tentando recuperar a mesma conexão 4G");
  if (cellular_.connect()) {
    log_.ok("4G recuperado");
    prepareClients();
    modemMqtt_.connect();
    return;
  }

  if (priority_.isActive()) return;

  log_.warn("4G não voltou. Tentando Wi-Fi");
  if (switchToWifi()) {
    log_.ok("Failover para Wi-Fi concluído");
    return;
  }
  log_.err("Nenhuma rede disponível após queda do 4G");
}

void ConnectivityManager::superviseWifi() {
  if (wifi_.isHealthy()) {
    log_.ok("Link Wi-Fi saudável. Permanecendo no Wi-Fi.");

    if (millis() - lastCellularReturn_ >= cfg::kCellularReturnIntervalMs) {
      lastCellularReturn_ = millis();
      if (sim_.detectConfirmedReady()) {
        log_.info("SIM voltou enquanto o sistema está no Wi-Fi. Tentando retornar ao 4G.");
        if (switchToCellular()) {
          log_.ok("Retorno automático ao 4G concluído");
          return;
        }
        log_.warn("SIM voltou, mas o retorno ao 4G falhou. Permanecendo no Wi-Fi.");
      }
    }
    return;
  }

  log_.warn("Link Wi-Fi degradado ou perdido");
  if (millis() - lastWifiRecovery_ < cfg::kWifiRecoveryIntervalMs) return;
  lastWifiRecovery_ = millis();

  log_.warn("Tentando recuperar a mesma conexão Wi-Fi");
  if (wifi_.connect()) {
    log_.ok("Wi-Fi recuperado");
    prepareClients();
    wifiMqtt_.connect();
    return;
  }

  if (priority_.isActive()) return;

  if (sim_.status() == SimMonitor::kReady) {
    log_.warn("Wi-Fi não voltou. Tentando 4G");
    if (switchToCellular()) {
      log_.ok("Failover para 4G concluído");
      return;
    }
  } else {
    log_.warn("Wi-Fi caiu e o SIM não está disponível para 4G");
  }
  log_.err("Nenhuma rede disponível após queda do Wi-Fi");
}

void ConnectivityManager::superviseNoInterface() {
  log_.warn("Nenhuma interface ativa. Tentando restabelecer conectividade");

  if (sim_.status() == SimMonitor::kReady) {
    if (switchToCellular()) {
      log_.ok("Conectividade restaurada via 4G");
      return;
    }
  } else {
    log_.warn("Sem SIM pronto para tentar 4G neste momento");
  }

  if (switchToWifi()) {
    log_.ok("Conectividade restaurada via Wi-Fi");
    return;
  }
  log_.err("Ainda sem conectividade disponível");
}

void ConnectivityManager::supervise() {
  if (!state_.systemReady) return;
  if (priority_.isActive()) {
    log_.info("Supervisão de rede pausada por prioridade MQTT");
    return;
  }
  if (millis() - lastNetworkCheck_ < cfg::kNetworkCheckIntervalMs) return;
  lastNetworkCheck_ = millis();

  log_.step("SUPERVISAO DE REDE");
  log_.info("Interface atual -> " + String(state_.displayName()));

  if (state_.usingGsm) superviseCellular();
  else if (state_.usingWifi) superviseWifi();
  else superviseNoInterface();
}
