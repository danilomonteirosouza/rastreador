/**
 * BoviTrace – firmware do rastreador (LilyGO TTGO T-Call A7670E V1.0)
 *
 * Este arquivo é apenas a raiz de composição: cria os objetos, liga as
 * dependências e executa setup()/loop(). A lógica fica em src/:
 *
 *   src/config    parâmetros (tópicos, tempos, operadoras) e certificado raiz
 *   src/core      log, janela de prioridade, estado da rede, tipos
 *   src/ports     interfaces (enlace de rede, transporte MQTT, GNSS, saídas)
 *   src/hal       hardware: canal AT do modem, monitor do SIM, GPIO
 *   src/adapters  implementações: 4G, Wi-Fi, MQTT via modem, MQTT via Wi-Fi, GNSS
 *   src/app       casos de uso: conectividade/failover, rastreamento, comandos
 *
 * Funcionalidades: failover 4G ⇄ Wi-Fi com supervisão contínua; MQTT(S) nativo
 * do modem no 4G e PubSubClient no Wi-Fi; publicação da posição a cada minuto;
 * comandos remotos com ACK e janela de prioridade; debounce de remoção e
 * reinserção do SIM, com retorno automático ao 4G.
 *
 * Credenciais: copie secrets.example.h para secrets.h (não versionado).
 */

#include "src/platform/board.h"

#include <StreamDebugger.h>

#include "src/adapters/a7670_gnss.h"
#include "src/adapters/cellular_link.h"
#include "src/adapters/modem_mqtt_transport.h"
#include "src/adapters/wifi_link.h"
#include "src/adapters/wifi_mqtt_transport.h"
#include "src/app/command_processor.h"
#include "src/app/connectivity_manager.h"
#include "src/app/tracker_service.h"
#include "src/config/app_config.h"
#include "src/core/logger.h"
#include "src/core/network_state.h"
#include "src/core/priority_window.h"
#include "src/hal/gpio_actuator.h"
#include "src/hal/modem_at.h"
#include "src/hal/sim_monitor.h"

// Espelha no monitor serial todo o tráfego AT do TinyGSM (comente para desligar).
#define DUMP_AT_COMMANDS

// ---------------------------------------------------------------- composição
SerialLogger logger(Serial);
PriorityWindow priority(cfg::kMqttPriorityHoldMs);
NetworkState network;

#ifdef DUMP_AT_COMMANDS
StreamDebugger atDebugger(SerialAT, Serial);
ModemAt modem(SerialAT, atDebugger, logger);
#else
ModemAt modem(SerialAT, SerialAT, logger);
#endif

SimMonitor sim(modem, logger);
GpioActuator outputs(cfg::kMotorPin, cfg::kLedPin);

CellularLink cellular(modem, sim, network, priority, logger);
WifiLink wifi(cfg::kWifiSsid, cfg::kWifiPassword, network, priority, logger);
ModemMqttTransport modemMqtt(modem, network, priority, logger);
WifiMqttTransport wifiMqtt(wifi, network, priority, logger);
A7670Gnss gnss(modem, logger);

ConnectivityManager connectivity(cellular, wifi, sim, modemMqtt, wifiMqtt, network, priority, logger);
CommandProcessor commands(outputs, network, priority, logger);
TrackerService tracker(gnss, priority, logger);

void wireDependencies() {
  // Esperas longas no modem/Wi-Fi mantêm o MQTT do Wi-Fi e a janela de prioridade em dia.
  auto keepAlive = []() {
    connectivity.serviceTransport();
    priority.refresh();
  };
  modem.setIdleHook(keepAlive);
  wifi.setIdleHook([]() { connectivity.serviceTransport(); });

  auto publish = [](const String& topic, const String& payload) { return connectivity.publish(topic, payload); };
  auto onMessage = [](const String& topic, const String& payload) { commands.handle(topic, payload); };

  modemMqtt.setMessageHandler(onMessage);
  wifiMqtt.setMessageHandler(onMessage);
  commands.setPublisher(publish);
  tracker.setPublisher(publish);
  tracker.setReadyCheck([]() { return network.systemReady && connectivity.mqttConnected(); });
}

// ---------------------------------------------------------------- setup
void setup() {
  Serial.begin(115200);
  delay(1000);

  logger.step("BOOT DO SISTEMA");
  logger.info("Início do sistema");
  logger.info("Modelo da placa: " + String(PRODUCT_MODEL_NAME));

  wireDependencies();

  outputs.begin();
  modem.setupPins();
  logger.ok("Pinos configurados");

  if (!modem.powerOn()) {
    logger.err("Encerrando setup por falha no modem");
    return;
  }

  if (!connectivity.bootConnect()) return;

  tracker.begin();
  logger.ok("Setup concluído");
}

// ---------------------------------------------------------------- loop
void loop() {
  connectivity.pollModem();
  connectivity.serviceTransport();
  priority.refresh();

  if (!network.systemReady) {
    delay(50);
    return;
  }

  if (priority.isActive()) {
    logger.info("Janela de prioridade MQTT ativa. Demais processos aguardando.");
    connectivity.serviceTransport();
    delay(5);
    return;
  }

  connectivity.supervise();
  connectivity.serviceTransport();

  connectivity.ensureMqtt();
  connectivity.serviceTransport();

  tracker.loop();
  connectivity.serviceTransport();

  delay(5);
}
