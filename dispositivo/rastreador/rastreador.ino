/**
 * BoviTrace – tracker firmware (LilyGO TTGO T-Call A7670E V1.0)
 *
 * This file is only the composition root: it creates the objects, wires the
 * dependencies and runs setup()/loop(). The code lives in src/:
 *
 *   src/core     shared code: platform, configuration, root certificate,
 *                logging and utilities (priority window)
 *   src/domain   business rules: entities, contracts (repositories) and
 *                use cases (connectivity/failover, tracking, commands)
 *   src/data     implementations: data sources (modem AT channel, SIM, GPIO)
 *                and repositories (4G, Wi-Fi, MQTT over the modem, MQTT over
 *                Wi-Fi, GNSS)
 *
 * Dependency rule: domain depends only on core; data implements the domain
 * contracts; this file is the only place that knows the concrete classes.
 *
 * Features: 4G ⇄ Wi-Fi failover with continuous supervision; native modem
 * MQTT(S) over 4G and PubSubClient over Wi-Fi; position published every
 * minute; remote commands with ACK and a priority window; SIM removal and
 * reinsertion debounce with automatic return to 4G; SMS alerts (4G connected,
 * left the geofence, test) to the number set in the app (rastreador/config).
 *
 * Credentials: copy secrets.example.h to secrets.h (not versioned).
 */

#include "src/core/platform/board.h"

#include <StreamDebugger.h>

#include "src/core/config/app_config.h"
#include "src/core/logging/logger.h"
#include "src/core/utils/priority_window.h"
#include "src/data/datasources/gpio_actuator.h"
#include "src/data/datasources/modem_at.h"
#include "src/data/datasources/sim_monitor.h"
#include "src/data/repositories/a7670_gnss.h"
#include "src/data/repositories/cellular_link.h"
#include "src/data/repositories/modem_mqtt_transport.h"
#include "src/data/repositories/modem_sms_sender.h"
#include "src/data/repositories/wifi_link.h"
#include "src/data/repositories/wifi_mqtt_transport.h"
#include "src/domain/entities/network_state.h"
#include "src/domain/usecases/command_processor.h"
#include "src/domain/usecases/connectivity_manager.h"
#include "src/domain/usecases/sms_alerts.h"
#include "src/domain/usecases/tracker_service.h"

// Uncomment to mirror ALL raw AT traffic on the serial monitor (debug only).
// Warning: the raw dump also shows the MQTT password sent to the modem.
// #define DUMP_AT_COMMANDS

// ---------------------------------------------------------------- composition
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
ModemSmsSender smsSender(modem, sim, logger);

ConnectivityManager connectivity(cellular, wifi, sim, modemMqtt, wifiMqtt, network, priority, logger);
CommandProcessor commands(outputs, cellular, wifi, network, priority, logger);
TrackerService tracker(gnss, priority, logger);
SmsAlerts smsAlerts(smsSender, cellular, network, logger);

void wireDependencies() {
  // Long modem/Wi-Fi waits keep the Wi-Fi MQTT session and the priority window up to date.
  modem.setIdleHook([]() {
    connectivity.serviceTransport();
    priority.refresh();
  });
  wifi.setIdleHook([]() { connectivity.serviceTransport(); });

  auto publish = [](const String& topic, const String& payload) { return connectivity.publish(topic, payload); };
  auto onMessage = [](const String& topic, const String& payload) {
    if (smsAlerts.handleMessage(topic, payload)) return;  // rastreador/config and rastreador/sms
    // Positions on the topic (the device's own echo or a simulation published on
    // the broker) go through the geofence check; they are not commands.
    GeoPosition received;
    if (topic == cfg::kTopicCommands && GeoPosition::parse(payload, received)) {
      logger.info("Position received on the topic: " + payload);
      smsAlerts.onPosition(received);
      return;
    }
    commands.handle(topic, payload);
  };

  modemMqtt.setMessageHandler(onMessage);
  // Bytes read while sending AT commands go to the MQTT parser (no reception is lost).
  modem.setUrcSink([](const String& chunk) { modemMqtt.feed(chunk); });
  wifiMqtt.setMessageHandler(onMessage);
  commands.setPublisher(publish);
  tracker.setPublisher(publish);
  tracker.setPositionListener([](const GeoPosition& p) { smsAlerts.onPosition(p); });
  smsAlerts.setPublisher(publish);
  commands.setAlertsStatus([]() { return smsAlerts.statusJson(); });
  tracker.setReadyCheck([]() { return network.systemReady && connectivity.mqttConnected(); });
}

// ---------------------------------------------------------------- setup
void setup() {
  Serial.begin(115200);
  delay(1000);

  logger.step("SYSTEM BOOT");
  logger.info("System start");
  logger.info("Board model: " + String(PRODUCT_MODEL_NAME));

  wireDependencies();

  outputs.begin();
  modem.setupPins();
  logger.ok("Pins configured");

  if (!modem.powerOn()) {
    logger.err("Stopping setup: modem failure");
    return;
  }

  if (!connectivity.bootConnect()) return;

  tracker.begin();
  logger.ok("Setup done");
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
    logger.info("MQTT priority window active. Other tasks waiting.");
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

  smsAlerts.loop();
  connectivity.serviceTransport();

  delay(5);
}
