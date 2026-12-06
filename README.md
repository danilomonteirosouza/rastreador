# BoviTrace – Cattle Tracker (device + mobile app)

Technical documentation of **BoviTrace**, a cattle monitoring and tracking system designed to prevent livestock theft (cattle rustling). It was developed at **AgroLab CRIA**, Escola Técnica Estadual Aderico Alves de Vasconcelos (ETEAAV, Goiana, Pernambuco, Brazil), under FACEPE project **ARC-0632-1.03/26** (FACEPE Call No. 19/2026 – CRIA Spaces).

> **Scope of this stage:** hardware device, embedded firmware, MQTT communication infrastructure and mobile app, integrated and validated in the lab.
> In a **second stage**, the device will be adapted into an **ear tag** and fitted to the animal with the help of specialized technical staff.

📘 **User Manual** (assembly, use, care and replication): [USER_MANUAL.md](USER_MANUAL.md)

---

## Table of contents

1. [Overview](#1-overview)
2. [System architecture](#2-system-architecture)
3. [Repository layout](#3-repository-layout)
4. [Communication protocol (MQTT)](#4-communication-protocol-mqtt)
5. [Device (ESP32 + A7670 firmware)](#5-device-esp32--a7670-firmware)
6. [Mobile app (Flutter)](#6-mobile-app-flutter)
7. [Credentials](#7-credentials)
8. [Operation](#8-operation)
9. [Troubleshooting](#9-troubleshooting)
10. [Known limitations](#10-known-limitations)
11. [Next steps](#11-next-steps)
12. [Maintaining this documentation](#12-maintaining-this-documentation)

---

## 1. Overview

BoviTrace has three tiers:

| Tier | Component | Role |
|---|---|---|
| **Device** | ESP32 + SIMCom A7670E modem (LTE Cat-1) with built-in GNSS – LilyGO TTGO T-Call A7670E board | Reads the position from satellites and publishes it over 4G or, when 4G is unavailable, over Wi-Fi |
| **Communication** | **HiveMQ Cloud** MQTT broker (TLS, port 8883, user/password) | Receives positions from the device and delivers them to the app; carries commands and acknowledgments |
| **Application** | **Flutter** app (Android and iOS) | Local sign-in, map with the animal, virtual fence (geofence) and alerts (animated in-app banner plus a selectable service: WhatsApp, CallMeBot, WhatsApp Cloud API, Telegram or SMS) |

Flow in short: the device reads the GNSS in ~1-minute cycles → publishes `latitude: X, longitude: Y` to the `rastreador` topic → the app, subscribed to the same topic, updates the map, measures the distance to the geofence center and, when the animal leaves the area or the device stays silent for 60 s, shows an in-app alert and sends the alert through the service chosen in the settings.

> Topic names, command names and the user-facing app texts are in Portuguese because the system is used in Brazil. All code, comments, logs and documentation are in English.

---

## 2. System architecture

### 2.1 Components

```mermaid
flowchart LR
    subgraph DEV["Device – LilyGO T-Call A7670E"]
        GNSS["Built-in GNSS<br/>(AT+CGNSSINFO)"]
        MODEM["SIMCom A7670E modem<br/>LTE Cat-1 + GSM"]
        ESP["ESP32<br/>layered firmware (src/)"]
        WIFI["ESP32 Wi-Fi<br/>(fallback)"]
        GNSS --- MODEM
        ESP <-- "UART (SerialAT)<br/>AT commands" --> MODEM
        ESP --- WIFI
    end

    subgraph CLOUD["Cloud"]
        BROKER["HiveMQ Cloud<br/>MQTT over TLS :8883<br/>user/password auth"]
    end

    subgraph PHONE["Farmer's phone"]
        APP["Flutter app v3.2<br/>(Clean Architecture)"]
        MAP["Map service (MapProvider)<br/>default: OpenStreetMap"]
        DB["SQLite<br/>(accounts and session)"]
        WA["Alert service (AlertService)<br/>WhatsApp · CallMeBot · Meta<br/>Telegram · SMS"]
        APP --> MAP
        APP --> DB
        APP --> WA
    end

    MODEM -- "4G: native modem MQTT(S) client<br/>(AT+CMQTT*, QoS 1)" --> BROKER
    WIFI -- "Wi-Fi: PubSubClient + WiFiClientSecure<br/>(QoS 0)" --> BROKER
    BROKER -- "subscription to rastreador<br/>(QoS 0)" --> APP
```

### 2.2 From a position to an alert

```mermaid
sequenceDiagram
    autonumber
    participant G as GNSS (A7670E)
    participant F as Firmware (ESP32)
    participant B as HiveMQ Cloud
    participant A as App
    participant W as Alert service

    F->>G: AT+CGNSSPWR=0 / AT+CGNSSMODE=1 / AT+CGNSSPWR=1
    Note over F: waits 30 s (first-fix window)
    loop every 5 s, up to 60 attempts
        F->>G: AT+CGNSSINFO
        G-->>F: +CGNSSINFO: ... lat, N/S, lon, E/W ...
    end
    F->>B: PUBLISH rastreador<br/>"latitude: -7.5612345, longitude: -35.0012345"
    B->>A: message delivery
    A->>A: updates the map, measures the distance to the geofence center
    alt distance > configured radius
        A->>A: animated "Saiu da área!" banner
        A->>W: sends "ALERTA: ... saiu da área de atuação"<br/>through the selected service
    end
    Note over A: no position for 60 s:<br/>"Sem sinal" banner + alert through the selected service
```

### 2.3 Device connectivity decision

```mermaid
flowchart TD
    B["Boot"] --> M{"Modem answered<br/>(AutoBaud)?"}
    M -- no --> X1["setup stops<br/>(device stays idle)"]
    M -- yes --> S{"SIM ready within 10 s?<br/>(AT+CPIN?)"}
    S -- no --> W1["Connect Wi-Fi<br/>(up to 30 s)"]
    S -- yes --> C["Carrier from the SIM (IMSI)<br/>→ its APN (VIVO, TIM or CLARO)"]
    C -- connected --> G["Internet over 4G"]
    C -- failed --> W1
    W1 -- connected --> WI["Internet over Wi-Fi"]
    W1 -- failed --> X2["setup stops"]
    G --> MQ["Native modem MQTT(S)"]
    WI --> MQW["MQTT through PubSubClient"]
    MQ --> R["systemReady = true<br/>main loop"]
    MQW --> R
```

---

## 3. Repository layout

```
rastreador/
├── README.md / USER_MANUAL.md        ← technical documentation and user manual
├── .gitignore                        ← ignores the local credential files
├── dispositivo/                      ← DEVICE (ESP32 firmware)
│   └── rastreador/                   ← Arduino sketch (folder named after the .ino)
│       ├── rastreador.ino            ← composition root (creates objects; setup/loop)
│       ├── src/
│       │   ├── core/                 ← platform, config, root certificate, logging, utils
│       │   ├── domain/               ← entities, contracts (repositories), use cases
│       │   └── data/                 ← data sources (AT channel, SIM, GPIO) and repositories
│       │                               (4G, Wi-Fi, MQTT over modem, MQTT over Wi-Fi, GNSS)
│       ├── utilities.h               ← LilyGO pin map (board selection)
│       ├── secrets.example.h         ← credentials template (copy to secrets.h)
│       └── readme.md                 ← basic AT commands for diagnostics
└── aplicativo/                       ← MOBILE APP (Flutter)
    ├── pubspec.yaml / pubspec.lock   ← dependencies and native splash setup
    ├── assets/                       ← lottie/ (original animations), branding/ (splash logo)
    ├── lib/
    │   ├── main.dart                 ← builds the dependency graph and runs the app
    │   ├── secrets.example.dart      ← credentials template (copy to secrets.dart)
    │   └── app/
    │       ├── bovitrace_app.dart    ← MaterialApp.router (theme + GoRouter)
    │       ├── core/                 ← shared, non-visual: constants, errors, logging, time,
    │       │                           utils, modules (screen contract)
    │       ├── domain/               ← entities, repositories (contracts), services, use cases
    │       ├── data/                 ← data sources, models, repositories, services
    │       └── presentation/         ← di/, navigation/, services/, shared/ (design system),
    │                                   pages/ (one isolated module per screen)
    ├── test/                         ← same tree as lib/app + architecture/ tests
    └── tool/check_page_removal.dart  ← proves that every screen can be removed safely
```

The two parts are independent: they are built with different tools and only talk through the MQTT broker. The files `dispositivo/rastreador/secrets.h` and `aplicativo/lib/secrets.dart` are **not versioned** (section 7).

---

## 4. Communication protocol (MQTT)

### 4.1 Broker

| Item | Value |
|---|---|
| Service | HiveMQ Cloud (project cluster) |
| Port | **8883** (MQTT over TLS) |
| Authentication | HiveMQ user and password (from `secrets.h` / `secrets.dart`) |
| Root certificate | ISRG Root X1 (Let's Encrypt), embedded in the firmware (`kRootCa`) |

### 4.2 Topics

| Topic | Published by | Subscribed by | Content |
|---|---|---|---|
| `rastreador` | device | app **and** device | GNSS position (text) and, in the other direction, commands to the device |
| `rastreador/ack` | device | app (SMS notices) | command and SMS acknowledgments (JSON) |
| `rastreador/status` | device | – (available for monitoring) | network report, answer to the `statusRede` command (JSON) |
| `rastreador/config` | app (**retained**) | device | SMS recipient and geofence for the device's own SMS alerts (JSON, 5.15) |
| `rastreador/sms` | app | device | request for a test SMS ("Enviar teste") (JSON) |
| `firstAttemptConnection` | device | – | `Communication working properly`, published on every successful MQTT connection |

### 4.3 Message formats

**Position** (`rastreador`), always 7 decimals, decimal degrees, south and west negative:

```
latitude: -7.5612345, longitude: -35.0012345
```

**Command acknowledgment** (`rastreador/ack`):

```json
{"type":"ack","cmd":"ligarLed","status":"ok","detail":"executed","network":"WiFi","millis":111704}
```

| Field | Values |
|---|---|
| `status` | `ok` (command recognized and applied) or `ignored` (unknown command) |
| `detail` | `executed`, `network status published` (for `statusRede`) or `unknown command` |
| `network` | `4G`, `WiFi` or `NONE` – interface in use |
| `millis` | time since the ESP32 booted, in ms |

**Network report** (`rastreador/status`), answer to the `statusRede` command:

```json
{"type":"network_status","active":"WiFi",
 "summary":"4G VIVO (APN zap.vivo.com.br): failed - no network registration: no signal (CSQ=99). In use: Wi-Fi 'my-network'",
 "cellular":{"connected":false,"name":"VIVO","mcc_mnc":"72406","apn":"zap.vivo.com.br","operator":"",
             "registration":"NOT_REGISTERED","attempt":"failed","detail":"no network registration: no signal (CSQ=99)",
             "signal_dbm":null,"ip":""},
 "wifi":{"connected":true,"name":"my-network","attempt":"connected","detail":"","signal_dbm":-55,"ip":"192.168.1.16"},
 "millis":123456}
```

| Field | Meaning |
|---|---|
| `active` | interface in use: `4G`, `WiFi` or `NONE` |
| `summary` | one line: carrier detected, APN, whether 4G connected and which network is in use |
| `cellular.name` / `mcc_mnc` | carrier of the SIM and its code, read from the IMSI (`AT+CIMI`) |
| `cellular.apn` | APN used in the last 4G attempt |
| `cellular.operator` / `registration` | network the modem sees now (`AT+COPS?`) and the registration state |
| `cellular.attempt` | `connected`, `failed`, `not_attempted`, `no_sim` or `unknown_carrier`; `detail` says why it failed |
| `wifi.name` | Wi-Fi network (SSID) |
| `signal_dbm` | signal in dBm, or `null` when unknown |

**Device alert config** (`rastreador/config`, published **retained** by the app; the device keeps it only in memory):

```json
{"sms_to":"5581999999999","fence":{"lat":-7.5805602,"lng":-35.0513954,"radius_m":800}}
```

`sms_to` empty = the device sends no SMS; `fence` is `null` until the app defines the center.

**Test SMS request** (`rastreador/sms`): `{"text":"..."}`. **SMS acknowledgment** (`rastreador/ack`): `{"type":"ack","cmd":"sms","status":"ok","detail":"geofence alert sent to ***9999",...}` – `status` `failed` brings the reason (e.g. `SMS not sent: not registered on a cellular network`).

**Formats accepted by the app** (tried in order – `CompositePositionParser`):

1. `latitude: <num>, longitude: <num>` (case-insensitive) – firmware format;
2. JSON `{"lat": <num>, "lng": <num>}`;
3. `<lat>,<lng>` (two comma-separated numbers).

Coordinates outside ±90 / ±180 are discarded.

### 4.4 Quality of service

| Path | QoS |
|---|---|
| Device → broker over 4G (native modem client) | 1 (publish and subscribe) |
| Device → broker over Wi-Fi (PubSubClient) | 0 (PubSubClient publishes at QoS 0) |
| Broker → app | 0 (`MqttQos.atMostOnce`) |

> The device publishes positions to and subscribes to the same `rastreador` topic. Positions received on the topic (its own echo, or a simulation published on the broker) go through the device's geofence check (5.15); they are not commands and get no ACK.

---

## 5. Device (ESP32 + A7670 firmware)

### 5.1 Hardware

| Item | Specification |
|---|---|
| Prototype board | **LilyGO TTGO T-Call A7670E** (version **V1.0**, per the board silkscreen) |
| Microcontroller | ESP32 (2.4 GHz Wi-Fi) |
| Modem | SIMCom A7670E – LTE Cat-1, with GSM |
| GNSS | built into the modem, accessed through `AT+CGNSS*` |
| SIM | carrier SIM with a data plan (Vivo, TIM or Claro preconfigured) |
| Power | per the board (USB/battery); the firmware does not read the battery |

**Pin map – LilyGO T-Call A7670 V1.0** (`LILYGO_T_CALL_A7670_V1_0` in `utilities.h`):

| Signal | GPIO | Notes |
|---|---|---|
| `MODEM_TX_PIN` | 26 | ESP32 TX → modem RX |
| `MODEM_RX_PIN` | 25 | ESP32 RX ← modem TX |
| `BOARD_PWRKEY_PIN` | 4 | modem power-on pulse |
| `MODEM_RESET_PIN` | 27 | modem reset, **active low** |
| `MODEM_DTR_PIN` | 14 | kept low |
| `MODEM_RING_PIN` | 13 | not used |
| `BOARD_LED_PIN` | 12 | board LED (not used) |
| Motor output (`cfg::kMotorPin`) | 17 | driven by `ligarMotor` / `desligarMotor` |
| LED output (`cfg::kLedPin`) | 33 | driven by `ligarLed` / `desligarLed` (inverted logic) |

**Using the LilyGO T-A7670SA R2** (also purchased by the project): comment out `LILYGO_T_CALL_A7670_V1_0` and uncomment `LILYGO_T_A7670` in `utilities.h`. Pins become:

| Signal | GPIO |
|---|---|
| `MODEM_TX_PIN` / `MODEM_RX_PIN` | 26 / 27 |
| `BOARD_PWRKEY_PIN` | 4 |
| `BOARD_POWERON_PIN` | 12 (must stay high to power the modem; handled by the firmware) |
| `MODEM_RESET_PIN` | 5 (active high) |
| `MODEM_DTR_PIN` | 25 |
| `MODEM_RING_PIN` | 33 – **conflicts with the LED output (GPIO 33)**: change `cfg::kLedPin` before using this board |
| `BOARD_BAT_ADC_PIN` | 35 (battery reading available on the board) |

### 5.2 Development environment

| Item | Detail |
|---|---|
| IDE | Arduino IDE 1.8.19 or 2.x (or PlatformIO) with the **ESP32 (Espressif)** 3.x core; the files in `src/` are compiled together with the sketch |
| Board | **ESP32 Dev Module** (validated; FQBN `esp32:esp32:esp32`) |
| Libraries | **TinyGSM** with `TINY_GSM_MODEM_A7670` support (the version shipped with the LilyGO-T-A76XX examples), **PubSubClient**, **StreamDebugger**; `WiFi` and `WiFiClientSecure` come with the ESP32 core |
| USB driver | per the board converter (CH340/CH9102) |
| Serial monitor | **115200 baud** |

### 5.3 Firmware architecture (Clean Architecture)

The firmware follows **SOLID** and **Clean Architecture**: the business rules (tracking, connectivity, commands) depend only on **contracts**; the hardware lives in implementations of those contracts. `rastreador.ino` is the **composition root** – the only place that knows the concrete classes.

```mermaid
flowchart TB
    INO["rastreador.ino<br/>composition root"]
    subgraph DOMAIN["src/domain"]
        UC["usecases/<br/>ConnectivityManager · TrackerService · CommandProcessor · SmsAlerts"]
        REPO["repositories/ (contracts)<br/>INetworkLink · IMessageTransport · IPositionProvider<br/>IActuator · ISimMonitor · ISmsSender"]
        ENT["entities/<br/>GeoPosition · NetworkState"]
    end
    subgraph DATA["src/data"]
        DS["datasources/<br/>ModemAt · SimMonitor · GpioActuator"]
        RP["repositories/<br/>CellularLink · WifiLink · ModemMqttTransport<br/>WifiMqttTransport · A7670Gnss · ModemSmsSender"]
    end
    CORE["src/core<br/>platform · config (app_config, root_ca) · logging · utils (PriorityWindow)"]
    INO --> UC & DS & RP
    UC --> REPO & ENT
    RP -.implements.-> REPO
    DS -.implements.-> REPO
    RP --> DS
    DOMAIN --> CORE
    DATA --> CORE
```

| Layer / file | Class | Responsibility |
|---|---|---|
| `core/platform/board.h` | – | TinyGSM modem model and the board pin map |
| `core/config/app_config.h` | `cfg::` | topics, timings, carriers (`kApns`), output pins; reads `secrets.h` |
| `core/config/root_ca.*` | `kRootCa` | ISRG Root X1 certificate (TLS) |
| `core/logging/logger.*` | `ILogger`, `SerialLogger` | `[millis ms] [INFO/OK/WARN/ERROR]` serial log |
| `core/utils/priority_window.h` | `PriorityWindow` | 5 s window that pauses non-critical tasks after a command |
| `core/utils/json_field.h` · `geo_math.h` | `json::`, `geo::` | flat JSON field reader; haversine distance |
| `domain/entities/` | `GeoPosition`, `NetworkState` | position (payload format) and active interface |
| `domain/repositories/` | `INetworkLink`, `IMessageTransport`, `IPositionProvider`, `IActuator`, `ISimMonitor` | contracts used by the use cases |
| `domain/usecases/connectivity_manager.*` | `ConnectivityManager` | boot (4G or Wi-Fi), supervision every 15 s, failover, `ensureMqtt`, unified publishing |
| `domain/usecases/tracker_service.*` | `TrackerService` | GNSS state machine and publishing |
| `domain/usecases/command_processor.*` | `CommandProcessor` | remote commands and ACK on `rastreador/ack` |
| `data/datasources/modem_at.*` | `ModemAt` | reset/PWRKEY, AutoBaud, AT commands and answers; exposes TinyGSM |
| `data/datasources/sim_monitor.*` | `SimMonitor` | `AT+CPIN?` with removal/return debounce |
| `data/datasources/gpio_actuator.h` | `GpioActuator` | GPIO 17 (motor) and 33 (LED) outputs |
| `data/repositories/cellular_link.*` | `CellularLink` | radio setup, registration, Vivo/TIM/Claro APNs, 4G health |
| `data/repositories/wifi_link.*` | `WifiLink` | Wi-Fi fallback and link health |
| `data/repositories/modem_mqtt_transport.*` | `ModemMqttTransport` | native A7670 MQTT(S): certificate, TLS, CONNECT, PUB, SUB, `+CMQTTRX*` reception |
| `data/repositories/wifi_mqtt_transport.*` | `WifiMqttTransport` | PubSubClient over `WiFiClientSecure` |
| `data/repositories/a7670_gnss.*` | `A7670Gnss` | turns GNSS on and parses `AT+CGNSSINFO` |
| `data/repositories/modem_sms_sender.*` | `ModemSmsSender` | SMS in text mode (`AT+CMGF=1`, `AT+CMGS`) |
| `domain/usecases/sms_alerts.*` | `SmsAlerts` | device-side SMS alerts: config from the app, geofence check, 4G-connected notice, test SMS (5.15) |

**Dependency rule:** `domain` includes only `core` and `domain`; `data` implements the domain contracts; only `rastreador.ino` knows the concrete classes. To swap a part (another modem, GPS or transport), implement the matching contract and change only the composition in `rastreador.ino`.

### 5.4 Startup (`setup`)

1. Opens the serial monitor (115200) and logs the board model (`PRODUCT_MODEL_NAME`).
2. `GpioActuator::begin()` and `ModemAt::setupPins()`: project outputs (GPIO 17 low, GPIO 33 high), modem power pin when present (`BOARD_POWERON_PIN`), reset, PWRKEY and DTR.
3. `ModemAt::powerOn()`: starts the modem UART at 115200, applies reset (100 ms + 2.6 s), pulses PWRKEY and searches the modem baud rate (`AutoBaud`, 13 rates, 10 tries each).
4. `ConnectivityManager::bootConnect()` waits for the SIM for up to **10 s**:
   - **SIM present:** registers and opens mobile data (5.5); falls back to Wi-Fi on failure;
   - **no SIM:** goes straight to Wi-Fi.
5. Prepares the MQTT client of the active interface and connects to HiveMQ (up to 5 attempts).
6. Sets `systemReady = true` and starts the first GNSS cycle (`TrackerService::begin()`).

If the modem does not answer, or there is no internet or MQTT, `setup` stops and the device stays idle until restarted.

### 5.5 Cellular network (4G)

The firmware reads the SIM IMSI (`AT+CIMI`, parsed from the raw answer); its first five digits (MCC+MNC) identify the carrier, and only that carrier's APN is used:

| Carrier | MCC+MNC | APN | User | Password |
|---|---|---|---|---|
| VIVO | 724-06, 724-10, 724-11, 724-23 | `zap.vivo.com.br` | `vivo` | `vivo` |
| TIM | 724-02, 724-03, 724-04 | `timbrasil.br` | `tim` | `tim` |
| CLARO | 724-05 | `claro.com.br` | `claro` | `claro` |

Only a SIM from an unknown carrier (e.g. some virtual operators) makes the firmware try every APN in the table order. The attempt then follows these steps:

1. **State cleanup:** closes previous data, `AT+CGATT=0`, `AT+CGACT=0,1` (no deregistration: `AT+COPS=2` would force a full network rescan).
2. **Radio setup:** `AT+CFUN=1`, `AT+CREG=2`, `AT+CGREG=2`, `AT+CEREG=2`, `AT+CNMP=2` (automatic mode).
3. **Automatic operator selection:** `AT+COPS=0`.
4. **Registration** (up to **120 s**, checked every 2 s): accepts "home" or "roaming". A cold LTE scan can take 30–90 s, so the radio is restarted (`AT+CFUN=0` → `AT+CFUN=1`, new operator selection) only after **60 s** without any signal (`CSQ=99`). If registration is denied, forces a new selection.
5. **Data:** `AT+CGATT=1` and `gprsConnect(APN, user, password)`; confirms with `isGprsConnected()` and logs the IP.

The SIM is checked (`AT+CPIN?`) before and during registration; if it stops being ready, the attempt is aborted.

### 5.6 Wi-Fi fallback

- Station mode (`WIFI_STA`) with the SSID and password from `secrets.h`;
- waits up to **30 s** for the connection;
- used when there is no SIM at boot, when every APN fails or when 4G drops and does not recover.

### 5.7 Network supervision (every 15 s)

| Situation | Action |
|---|---|
| On 4G, SIM removed (2 consecutive "absent" readings, at least 4 s apart) | immediate switch to Wi-Fi |
| On 4G, healthy link (SIM ready + registered + data up) | stays on 4G |
| On 4G, degraded link | every 20 s: tries to reopen 4G; if it fails, switches to Wi-Fi |
| On Wi-Fi, healthy link | stays; every 30 s checks whether the SIM is back (2 consecutive "ready" readings) and, if so, returns to 4G |
| On Wi-Fi, link lost | every 15 s: reconnects Wi-Fi; if it fails and there is a SIM, switches to 4G |
| No active interface | tries 4G (when there is a SIM), then Wi-Fi |

On every interface switch, the previous MQTT client is closed and the new one is connected.

### 5.8 MQTT over the modem (4G)

| Step | Commands |
|---|---|
| Root certificate | `AT+CCERTLIST`; if `hivemq_ca.pem` is missing, `AT+CCERTDOWN="hivemq_ca.pem",<size>` and the PEM |
| TLS context 0 | `AT+CSSLCFG="sslversion",0,4` · `"authmode",0,1` (server verification) · `"ignorelocaltime",0,1` · `"enableSNI",0,1` · `"cacert",0,"hivemq_ca.pem"` |
| Service | `AT+CMQTTSTOP` (cleanup) → `AT+CMQTTSTART` |
| Client 0 | `AT+CMQTTREL=0` → `AT+CMQTTACCQ=0,"<clientId>",1` (SSL client) → `AT+CMQTTSSLCFG=0,0` |
| Connection | `AT+CMQTTCONNECT=0,"tcp://<server>:8883",60,1,"<user>","<password>"` – 60 s keep-alive, clean session; success = `+CMQTTCONNECT: 0,0` |
| Publish | `AT+CMQTTTOPIC` → `AT+CMQTTPAYLOAD` → `AT+CMQTTPUB=0,1,60,0` (QoS 1, not retained); success = `+CMQTTPUB: 0,0` |
| Subscribe | `AT+CMQTTSUBTOPIC=0,<len>,1` → `AT+CMQTTSUB=0`; success = `+CMQTTSUB: 0,0` |
| Reception | unsolicited `+CMQTTRXSTART` → `+CMQTTRXTOPIC` → `+CMQTTRXPAYLOAD` → `+CMQTTRXEND`, assembled in `ModemMqttTransport::processLine` and queued; the queue is delivered from the main loop. Bytes read while other AT commands run (flushes, answers, `waitResult`) are handed to the same parser (`ModemAt::setUrcSink`), so no reception is lost – e.g. the retained config that arrives right after `SUBACK` |
| Drop | `+CMQTTDISC` marks the session as disconnected; `ConnectivityManager::ensureMqtt` reconnects |
| Shutdown | `AT+CMQTTDISC=0,120` → `AT+CMQTTREL=0` → `AT+CMQTTSTOP` |

- **Client ID:** `ESP32-A7670E-<ESP32 MAC in hex>` (unique per board).
- **On connect:** publishes `Communication working properly` to `firstAttemptConnection` and subscribes to `rastreador`, `rastreador/config` and `rastreador/sms` (same on Wi-Fi).
- **Password out of the log:** the serial monitor shows `AT+CMQTTCONNECT` with the password masked (`********`); the command sent to the modem is unchanged.

### 5.9 MQTT over Wi-Fi

- `PubSubClient` over `WiFiClientSecure`, with the ISRG Root X1 certificate (`setCACert(kRootCa)`);
- same server, port, credentials and client ID as 4G;
- up to 5 attempts per connection; the client `loop()` runs at several points of the main loop and during modem waits (`ConnectivityManager::serviceTransport`);
- 512-byte message buffer (`WifiMqttTransport`).

### 5.10 GNSS reading and position publishing

Implemented by `TrackerService` (states) and `A7670Gnss` (AT commands):

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> PowerOn: new cycle (every 60 s,<br/>when MQTT is connected)
    PowerOn --> WaitBeforeRead: CGNSSPWR=0, CGNSSMODE=1,<br/>CGNSSPWR=1 · waits 30 s
    PowerOn --> Idle: GNSS failed to turn on
    WaitBeforeRead --> ReadAttempt: wait elapsed
    ReadAttempt --> Publish: valid coordinates
    ReadAttempt --> WaitBeforeRead: no fix · waits 5 s
    ReadAttempt --> Idle: 60 attempts without a fix
    Publish --> Idle: publishes to rastreador
```

- **Reading:** `AT+CGNSSINFO`. The answer is comma-separated; fields **5** (latitude), **6** (N/S), **7** (longitude) and **8** (E/W) are used, in decimal degrees. South and west become negative. Empty readings or `0,0` are discarded.
- **Cadence:** a cycle starts every 60 s (from the start of the previous one) once the previous cycle is over. Since GNSS is powered up every cycle with a 30 s initial wait, a position is published at least 30 s after the cycle starts; the usual interval is ~60 s and grows when the fix takes longer.
- **Non-blocking:** the state machine advances on every `loop` pass without blocking supervision or MQTT.

### 5.11 Remote commands

Messages received on `rastreador` (command names are protocol values):

| Command (payload) | Action | ACK |
|---|---|---|
| `ligarMotor` | GPIO 17 high | `status: ok` |
| `desligarMotor` | GPIO 17 low | `status: ok` |
| `ligarLed` | GPIO 33 low (on) | `status: ok` |
| `desligarLed` | GPIO 33 high (off) | `status: ok` |
| `statusRede` | publishes the network report on `rastreador/status` (4.3) | `status: ok`, `detail: network status published` |
| `latitude: X, longitude: Y` | geofence check (5.15), e.g. a simulated position | no ACK |
| anything else | none | `status: ignored` |

Every received message opens a **5 s priority window**: non-critical tasks (supervision, reconnections, GNSS) wait so the command is handled immediately.

### 5.12 Timing parameters

All constants live in `src/core/config/app_config.h` (namespace `cfg`).

| Constant | Value | Use |
|---|---|---|
| `kGpsIntervalMs` | 60 s | interval between GNSS cycle starts |
| `kGpsInitialWaitMs` | 30 s | wait after turning GNSS on |
| `kGpsRetryWaitMs` | 5 s | interval between readings without a fix |
| `kGpsMaxAttempts` | 60 | readings per cycle |
| `kNetworkCheckIntervalMs` | 15 s | network supervision |
| `kMqttReconnectIntervalMs` | 5 s | minimum interval between MQTT reconnections |
| `kCellularRecoveryIntervalMs` | 20 s | 4G recovery attempts |
| `kWifiRecoveryIntervalMs` | 15 s | Wi-Fi recovery attempts |
| `kSimPollIntervalMs` | 4 s | minimum interval between SIM readings in supervision |
| `kCellularReturnIntervalMs` | 30 s | return-to-4G check while on Wi-Fi |
| `kMqttPriorityHoldMs` | 5 s | priority window after a received message |
| `kSimAbsentConfirmThreshold` / `kSimReadyConfirmThreshold` | 2 / 2 | readings that confirm SIM removal/return |
| `kBootSimWaitMs` | 10 s | SIM wait at boot |
| `kWifiConnectTimeoutMs` | 30 s | Wi-Fi connection wait |
| `kRegistrationTimeoutMs` | 120 s | mobile network registration wait |
| `kRadioRecoveryAfterMs` | 60 s | continuous `CSQ=99` before restarting the radio |
| `kRegistrationPollMs` | 2 s | signal/registration polling during registration |

### 5.13 Logs

- Every step is logged with `[<millis> ms] [INFO|OK|WARN|ERROR]` and `==== STEP ====` headers.
- `#define DUMP_AT_COMMANDS` (in `rastreador.ino`, **off by default**) mirrors all raw AT traffic between ESP32 and modem on the serial monitor (`StreamDebugger`). Enable it only for debugging: the raw dump also shows the MQTT password sent to the modem.
- With the dump off, the broker password never appears in the log: `AT+CMQTTCONNECT` is logged masked (`********`), including the modem's echo of the command.

### 5.14 Flashing

1. Copy `secrets.example.h` to `secrets.h` in the same folder and fill it in (section 7).
2. Check the board selected in `utilities.h` (section 5.1).
3. Open `dispositivo/rastreador/rastreador.ino` in the Arduino IDE (`src/` is included automatically), select **ESP32 Dev Module** and the serial port.
4. Upload; open the serial monitor at 115200 to follow the boot.


### 5.15 SMS alerts sent by the device

The device sends SMS through its own SIM (Vivo, TIM or Claro), **without the app having to stay open**:

| When | SMS text (plain ASCII, up to 160 characters) |
|---|---|
| 4G comes up (once per boot) | `BoviTrace: rastreador conectado ao 4G VIVO (sinal -87 dBm).` |
| a position falls outside the geofence (once per exit; re-armed when it comes back) | `BoviTrace ALERTA: rastreador saiu da area. Dist 1496 m (raio 800 m). Local: https://maps.google.com/?q=<lat>,<lng>` |
| test requested by the app (`rastreador/sms`) | the text sent by the app |

- **No number stored on the device:** the app publishes the recipient and the geofence **retained** on `rastreador/config` (6.9); the broker hands it over on every device connection and the device keeps it only in memory. Changing the number or the area in the app is enough.
- **Positions checked:** every GPS fix and every position received on the `rastreador` topic. Publishing a position outside the area on the broker simulates an exit (the app reacts too).
- **Sending:** from the main loop (never inside the MQTT callback), only when the SIM is registered on a cellular network; up to 5 tries, 60 s apart. Each result is acknowledged on `rastreador/ack` (`cmd: sms`) with the recipient masked (`***3033`).
- `statusRede` includes `"alerts":{"sms_to":"***3033","fence":{...},"outside":false}`.

---

## 6. Mobile app (Flutter)

### 6.1 Technologies

| Item | Version / use |
|---|---|
| Flutter / Dart | Flutter 3.47 (stable), Dart 3.13 |
| Android build | Gradle 9.3.1, Android Gradle Plugin 9.1.0, Kotlin 2.4.0, Java 17 |
| `get_it` | dependency injection (global + per screen) |
| `go_router` | navigation built from the screen modules |
| `flutter_bloc` / `equatable` | controllers (Cubit) and value equality |
| `mqtt_client` | MQTT client (TLS) |
| `flutter_map` / `latlong2` | tile map engine (used by the default provider) |
| `sqflite` / `path` | local **SQLite** database (accounts and session) |
| `crypto` | HMAC-SHA256 for PBKDF2 password hashing |
| `shared_preferences` | settings stored on the device |
| `lottie` | vector animations (4 original project animations) |
| `flutter_animate` / `animations` | motion design: staggered entrances, micro-interactions, Material Motion transitions |
| `flutter_native_splash` | native splash (Android 12+ and earlier, iOS) |
| `http` | calls the alert service APIs (CallMeBot, Telegram, WhatsApp Cloud API) |
| `url_launcher` | opens WhatsApp and SMS links |
| `bloc_test`, `flutter_test` | tests |

Identification: Android `applicationId`/`namespace` `com.example.app`; display name **BoviTrace** (Android and iOS); `INTERNET` permission.

### 6.2 Architecture: Clean Architecture with independent screens

```
lib/app/
├── core/          shared and reusable, NON-visual
├── domain/        business rules (pure Dart)
├── data/          implementations and external access
└── presentation/  everything visual, controllers, navigation and injection
```

```mermaid
flowchart LR
    PRES["presentation<br/>pages · controllers · services · shared UI · navigation · di"]
    DOM["domain<br/>entities · repositories (contracts) · services · usecases"]
    DATA["data<br/>datasources · models · repositories · services"]
    CORE["core<br/>constants · errors · logging · time · utils · modules"]
    PRES --> DOM
    DATA --> DOM
    PRES --> CORE
    DOM --> CORE
    DATA --> CORE
    PRES -. "only presentation/di/injection.dart" .-> DATA
```

| Folder | Contents |
|---|---|
| `core/constants` | `AppConstants` (default topic, 500 m radius, 60 s offline threshold, 5 s monitor tick, splash duration), `StorageKeys` |
| `core/errors` | `Result`, `Success`, `Failure` |
| `core/logging` · `core/time` | `Logger` (`ConsoleLogger`, `SilentLogger`) · `Clock` |
| `core/utils` | `GeoMath` (haversine), `TextValidators` (name, e-mail, password, strength), `PhoneNumber`, `SmsText` (plain-ASCII single SMS) |
| `core/modules` | `PageModule` – the screen contract |
| `domain/entities` | `GeoPoint`, `User`, `AppSettings`, `BrokerConfig`, `ConnectionStatus`, `TelemetryMessage`, `Geofence`, `TrackerEvent`, `AlertRecipient`, `DeviceConfig`, `DeviceAck` |
| `domain/repositories` | contracts: `AuthRepository`, `TelemetryRepository`, `SettingsRepository`, `AlertService` (+ `AlertRecipientDiscovery`, `AlertsSentByDevice`), `PasswordHasher` |
| `domain/services` | `GeofenceMonitor`, `OfflineWatchdog`, `PositionParser` strategies, `AlertServiceRegistry` |
| `domain/usecases` | `auth/` (login, register, logout, restore session) · `telemetry/` (connect, disconnect, watch) · `monitoring/` (evaluate position, check silence, recenter, set radius, reset alerts) · `alerts/` (notify tracker event, send test alert, discover alert chat, publish device config, message formatter) · `settings/` (load, save) |
| `data/datasources` | `local/` (SQLite users/session, shared_preferences) · `remote/` (MQTT client factory) · `device/` (SMS through the phone's SIM) |
| `data/models` | `UserModel`, `SettingsModel` |
| `data/repositories` | `LocalAuthRepository`, `MqttTelemetryRepository`, `PrefsSettingsRepository` |
| `data/services` | `Pbkdf2PasswordHasher`; `alerts/` – the six `AlertService` implementations (6.9) |
| `presentation/di` | `injection.dart` – the **global** injection |
| `presentation/navigation` | `Routes`, `AppRouter` (GoRouter), `AppNavigator` (safe navigation) |
| `presentation/services` | app-wide services: `AuthSession`, `SettingsStore`, `TelemetrySession`, `TrackerMonitor`, `AlertDispatcher`, `DeviceConfigSync` |
| `presentation/shared` | design system: `theme/`, `animations/`, `map/`, `widgets/` |
| `presentation/pages/<screen>/` | one module per screen: `*_module.dart`, `*_injection.dart`, `*_controller.dart`, `*_page.dart`, `widgets/` |

### 6.3 Independent screens

Each screen is a self-contained module that implements `PageModule` (`core/modules/page_module.dart`):

```dart
abstract class PageModule {
  String get name;              // route name
  void register(GetIt di);      // the screen's own injection (controller, widgets)
  List<RouteBase> get routes;   // the screen's own GoRoute(s)
}
```

```
presentation/pages/home/
├── home_module.dart       implements PageModule (route + register)
├── home_injection.dart    registers HomeController in get_it
├── home_controller.dart   Cubit: banner, map re-center, notices
├── home_page.dart
└── widgets/               map_layer, top_bar, map_actions, data_sheet, connect_cta,
                           position_tiles, geofence_card, last_update_label,
                           raw_message_line, alert_banner, map_markers, connection_pill
```

The global injection (`presentation/di/injection.dart`) registers core, data, use cases and the app-wide services, then calls `register` on every module of the list:

```dart
const List<PageModule> appModules = [
  SplashModule(), LoginModule(), RegisterModule(), HomeModule(), SettingsModule(),
];
```

**Decoupling rules (enforced by tests):**

- no file in `pages/X/` imports anything from `pages/Y/` – screens navigate by **route name** only;
- only `presentation/di/injection.dart` references the page modules;
- controllers use use cases or app-wide services – never repositories, data sources or MQTT/SQLite directly;
- what belongs to the whole app (MQTT session, monitoring, alerts, signed-in user, settings) lives in `presentation/services`, outside every screen, so removing a screen does not stop monitoring or alerts.

**To remove a screen:** delete its folder and its line in `appModules`. `AppNavigator` ignores or redirects navigation to routes that no longer exist, and the router's `errorBuilder` falls back to an available screen. `tool/check_page_removal.dart` proves it: for each screen it builds a copy of the project without that screen and runs the analyzer and the tests.

### 6.4 Navigation (go_router)

```mermaid
flowchart LR
    NS["Native splash<br/>(logo)"] --> SP["/splash<br/>animated pin + brand"]
    SP -- "remembered session" --> H["/home<br/>(map + sheet)"]
    SP -- "no session" --> L["/login"]
    L -- "Criar conta" --> R["/register"]
    R -- "success animation" --> H
    L -- "sign in" --> H
    H -- "settings button" --> C["/settings"]
    C -- "Sair da conta" --> L
```

- `AppRouter` builds the `GoRouter` from the routes declared by the modules.
- `redirect`: without a session, private routes go to `/login`; with a session, `/login` and `/register` go to `/home` (when those screens exist).
- Transitions (`BoviTransitions`): *fade through* (splash → login → home), horizontal *shared axis* (login ⇄ register) and vertical *shared axis* (home → settings).
- Screens call `context.goTo(Routes.home)` / `context.pushTo(Routes.settings)`; buttons that lead to a missing screen are hidden (`context.canOpen`).

### 6.5 Dependency injection (get_it)

| Registered in | What |
|---|---|
| Global (`presentation/di/injection.dart`) | `Logger`, `Clock`; data sources and repositories; `GeofenceMonitor`, `OfflineWatchdog`; every use case; app-wide services (`SettingsStore`, `AuthSession`, `TelemetrySession`, `TrackerMonitor`, `AlertDispatcher`), `AlertServiceRegistry`, `MapProviderRegistry`, `AppNavigator`, `AppRouter` |
| Per screen (`<screen>_injection.dart`) | the screen controller (`registerFactory`), created when the route is opened and closed with it |

### 6.6 MQTT connection

| Parameter | Value |
|---|---|
| Implementation | `MqttTelemetryRepository` (`MqttServerClient.withPort(host, clientId, 8883)`) |
| Security | `secure = true`, `SecurityContext.defaultContext` (system certificates) |
| Keep-alive / timeout | 20 s / 10 s |
| Client ID | `<user>-app-<random code>`, fixed while the app runs (two phones with the same user do not kick each other out) |
| Subscription | configured topic (default `rastreador`) and `<topic>/ack` (device SMS notices), QoS 0 |

**Connection rules:**

- **Connecting:** the button shows a spinner and is blocked; new requests are ignored (`TelemetrySession`).
- **Connected:** connecting is blocked – only **disconnecting** is allowed; broker fields become read-only. To change the broker, disconnect, edit and connect again.
- **Superseded connections:** every connection has a generation number; an old attempt that completes after being superseded is closed and events from old clients are ignored.
- The app does **not** connect automatically on launch.

### 6.7 Geofence

- **Rule:** `GeofenceMonitor` (domain service), applied app-wide by `TrackerMonitor`.
- **Center:** the **first received position**, or at any time the **flag** button (home) / **Usar posição atual como centro** (settings).
- **Radius:** 50 m to 5 km in the settings (default **500 m**; invalid values fall back to 500).
- **Distance:** haversine (`GeoMath.distanceMeters`).
- **Alert:** **one** `LeftGeofence` per exit; re-armed when the animal returns (`ReturnedToGeofence`), when the center changes or on every new connection.
- **Drawing:** circle in real meters (`CircleLayer`), violet center marker and an animated radar marker that turn red when the animal is outside.

### 6.8 Offline alert

- `OfflineWatchdog` is evaluated every **5 s** while connected.
- After **60 s** without a valid position it raises **one** `TrackerOffline` (with the last known location); a new position or connection re-arms it.

### 6.9 Alerts (in-app and selectable service)

- `TrackerMonitor` publishes the events; the home screen shows an **animated banner** (Lottie, haptics, shake) that disappears after 8 s or when swiped up.
- `AlertDispatcher` (app-wide) sends every alert event (`LeftGeofence`, `TrackerOffline`) through `NotifyTrackerEvent`, which picks the service chosen in **Configurações → Alertas** from `AlertServiceRegistry`, checks the fields that service requires and calls `AlertService.send`.
- Each alert goes out **once** per event (re-armed as described in 6.7 and 6.8). Delivery problems show up as a snackbar.
- **Enviar teste** (settings) sends a test message through the selected service.

**The `AlertService` contract** (`domain/repositories/alert_service.dart`):

```dart
abstract interface class AlertService {
  String get id;                        // saved in the settings
  String get displayName;               // shown in the settings (Portuguese)
  String get description;
  String get setupHint;
  Set<AlertField> get requiredFields;   // phone, apiKey and/or chatId
  bool get isAutomatic;                 // sent without user action?
  bool get isAvailable;                 // false when secrets.dart lacks credentials
  Future<Result<void>> send({required AlertRecipient recipient, required String message});
}
```

Services that can find the recipient by themselves also implement `AlertRecipientDiscovery` (Telegram's **Detectar** button).

**Available services** (`data/services/alerts/`):

| Service (`id`) | How it sends | Recipient fields | Cost | Setup |
|---|---|---|---|---|
| WhatsApp – open chat (`whatsapp_link`, default) | opens `https://wa.me/<number>?text=<message>`; the user taps Send | phone | free | none |
| CallMeBot (`callmebot`) | automatic: `GET https://api.callmebot.com/whatsapp.php?phone=+<number>&text=…&apikey=…` | phone + personal key | free (personal use, not official) | each recipient activates CallMeBot once and pastes the key |
| WhatsApp Cloud API – Meta (`whatsapp_cloud`) | automatic: `POST https://graph.facebook.com/v23.0/<phone-number-id>/messages` with an approved template; the alert text goes in the body variable `{{1}}` (line breaks become ` · `) | phone | paid per message | Meta Business account, dedicated number, approved template; credentials in `secrets.dart` |
| Telegram bot (`telegram`) | automatic: `POST https://api.telegram.org/bot<token>/sendMessage` | chat id (**Detectar** reads it from `getUpdates`) | free | bot created with @BotFather; token in `secrets.dart` |
| SMS by the tracker – board SIM (`device_sms`) | **the device sends it** (5.15): the app only publishes the recipient and the geofence, retained, on `<topic>/config` (`DeviceConfigSync`, whenever they change and on every connection); alerts work even with the app closed. "Enviar teste" publishes `{"text":…}` on `<topic>/sms`. The app does not send these alerts itself (`AlertsSentByDevice`) and shows the device's SMS acknowledgments as notices ("A placa enviou o SMS de alerta…") | phone | per the board SIM plan | none on the board: the number is never stored there |
| SMS – phone SIM (`sms`) | automatic on Android through `SmsManager` (`MainActivity.kt`, channel `bovitrace/sms`), waiting for the "sent" report of every part; without the `SEND_SMS` permission, or on iPhone, opens the SMS app with the message ready | phone | per the phone's plan | the permission is requested once |

Phone numbers keep digits only and must include the **country and area codes** (e.g. `5581999999999`); services that need it get the `+` prefix (`PhoneNumber.international`). Without the required field the app shows, e.g., "Defina o telefone de notificação para enviar alertas".

**Adding a service** (e-mail, push, another SMS gateway…): implement `AlertService` in `data/services/alerts/` and add it to the `AlertServiceRegistry` list in `presentation/di/injection.dart`. It shows up in the settings automatically.

Messages (user-facing, Portuguese):

```
ALERTA: o tópico rastreador saiu da área de atuação.
Localização atual: latitude: ..., longitude: ...
Centro da área: latitude: ..., longitude: ...
Distância do centro: ... m
Raio configurado: ... m
```

```
ALERTA: o tópico rastreador está desconectado.
Última localização recebida: latitude: ..., longitude: ...
```

### 6.10 Map services (provider-agnostic)

The app does not depend on a specific map service. The contract is the abstract `MapProvider` (`presentation/shared/map`); the screen hands it a `MapScene` (position, geofence, markers, overlay padding) and the provider draws it.

- **Tile services** (MapTiler, Mapbox, Esri, Thunderforest, Stadia…): just **extend `TileMapProvider`** with the URL, attribution and key.
- **Other engines** (e.g. Google Maps): extend `MapProvider` and implement `buildMap`.
- **Registration:** add the provider to `MapProviderRegistry` in `presentation/di/injection.dart`; it shows up in Settings → Mapa. Providers missing their key (`requiresMissingKey`) are not used – the app falls back to OpenStreetMap.

```dart
// Example: paid tile service (the key lives in secrets.dart).
class MapTilerProvider extends TileMapProvider {
  const MapTilerProvider({required this.apiKey});
  final String apiKey;
  @override String get id => 'maptiler';
  @override String get displayName => 'MapTiler Streets';
  @override String get urlTemplate =>
      'https://api.maptiler.com/maps/streets-v2/{z}/{x}/{y}.png?key={key}';
  @override Map<String, String> get urlParameters => {'key': apiKey};
  @override List<String> get attributions => ['© MapTiler', '© OpenStreetMap contributors'];
  @override bool get requiresMissingKey => apiKey.isEmpty;
}
```

The default `OpenStreetMapProvider` follows the OSM tile usage policy: visible attribution ("© OpenStreetMap contributors") kept above the bottom sheet, and an app identification header.

### 6.11 Design system and motion design

`presentation/shared` holds the visual identity shared by every screen:

| Element | Definition |
|---|---|
| Colors | background `#07111F`, surfaces `#0E1B2E`/`#15253D`, mint `#64FFDA` (brand), violet `#7C83FF`, success `#3DDC97`, warning `#FFC857`, danger `#FF5C7A`; brand gradient mint → violet |
| Shape | radii 12/18/24/32; glass (blur + translucency + light border); 4 pt grid |
| Typography | Material 3 with weights 600–900 and tabular figures for metrics |
| Motion | 160/320/600 ms; "emphasized" curve (0.2, 0, 0, 1) for entrances; 70 ms stagger |
| Transitions | Material Motion: fade through, horizontal and vertical shared axis |
| Micro-interactions | buttons shrink and give light haptics (`Pressable`); fields glow on focus; values slide when they change; the status dot pulses |

Original **Lottie** animations (`assets/lottie/`, generated by code, no third-party files):

| File | Use |
|---|---|
| `pin.json` | pin that drops, bounces and floats – app brand (splash and login) |
| `radar.json` | concentric waves – tracker marker and connect card |
| `success.json` | drawn circle + check – account created, back inside the geofence |
| `alert.json` | pulsing ring with an exclamation mark – alert banner |

### 6.12 Screens

| Screen | Content and motion |
|---|---|
| Native splash | `#07111F` background with the brand pin |
| Animated splash | the pin drops (Lottie), the brand appears with a shimmer; the remembered session is restored meanwhile (≥ 2.6 s) |
| Login | animated "aurora" background, Lottie pin, glass card with e-mail and password; the card shakes on error |
| Register | name, e-mail, password with an **animated strength meter**, confirmation; per-field validation; success Lottie at the end |
| Home | **full-screen** map; glass top bar with avatar (initials), greeting and **ONLINE/CONECTANDO/OFFLINE** pill; floating **set center** and **re-center** buttons; **draggable sheet** with "updated … ago", latitude/longitude, geofence card (inside/outside, distance, radius) and the latest raw message; "Sem conexão" card with the radar Lottie |
| Settings | glass sections: **Conexão** (state, fields, connect/disconnect), **Cerca virtual** (radius slider), **Alertas** (service list, the fields that service needs and **Enviar teste**), **Mapa** (service) and **Conta** (user and sign-out) |

Radius, alert service and its fields, and map service are **saved immediately**; broker data is saved when connecting. The broker password is never saved (section 7).

### 6.13 Local accounts (SQLite)

- **Where:** `bovitrace.db` (SQLite, `sqflite`) in the app data folder; nothing is sent to servers.
- **Tables:** `users(id, name, email UNIQUE, password_hash, salt, created_at)` and `session(id = 1, user_id, started_at)`.
- **Passwords:** never stored as text; **PBKDF2-HMAC-SHA256** with 60,000 iterations, a random 16-byte salt and constant-time comparison; hashing runs in a separate *isolate*.
- **Rules:** name with 3+ letters; valid, unique e-mail (stored lowercase); password with 8+ characters mixing letters and digits.
- **Sign-in:** the same message ("E-mail ou senha incorretos") for unknown e-mail and wrong password.
- **Session:** remembered until "Sair da conta".

### 6.14 Build, tests and run

```bash
cd aplicativo
cp lib/secrets.example.dart lib/secrets.dart   # and fill it in (section 7)
flutter pub get
flutter analyze                                # static analysis (no issues)
flutter test                                   # 86 tests (unit + architecture)
dart run tool/check_page_removal.dart          # proves every screen can be removed
flutter run                                    # phone connected over USB
flutter build apk --release                    # Android APK
```

Tests (`test/`, same tree as `lib/app`): position parsers, geofence and offline rules, alert messages, alert service registry and every alert service (HTTP calls simulated with `MockClient`, SMS gateway faked), PBKDF2 (reference vectors), local authentication (register, login, session, logout), `TelemetrySession` (repeated taps, connected guard, messages), `TrackerMonitor`, screen controllers, Lottie assets, map registry, plus `architecture/layer_dependencies_test.dart` and `architecture/page_isolation_test.dart`.

> Behind HTTPS inspection (corporate certificate), Gradle may fail with `PKIX path building failed`. Build with the Windows certificate store: `JAVA_TOOL_OPTIONS=-Djavax.net.ssl.trustStoreType=Windows-ROOT`.

To regenerate the native splash after changing the logo in `assets/branding/`: `dart run flutter_native_splash:create`.

---

## 7. Credentials

Credentials are **not in the repository**. Each part has a versioned template and a local file ignored by Git:

| Part | Template (versioned) | Local file (not versioned) | Content |
|---|---|---|---|
| Device | `dispositivo/rastreador/secrets.example.h` | `dispositivo/rastreador/secrets.h` | `WIFI_SSID`, `WIFI_PASSWORD`, `MQTT_SERVER`, `MQTT_USER`, `MQTT_PASSWORD` |
| App | `aplicativo/lib/secrets.example.dart` | `aplicativo/lib/secrets.dart` | `kMqttHost`, `kMqttUser`, `kMqttPassword` (initial values of the settings); optional alert services: `kTelegramBotToken`, `kWhatsAppCloudToken`, `kWhatsAppCloudPhoneNumberId`, `kWhatsAppCloudTemplate`, `kWhatsAppCloudLanguage` (empty = service disabled) |

```cpp
// secrets.h
#define WIFI_SSID      "network-name"
#define WIFI_PASSWORD  "network-password"
#define MQTT_SERVER    "<cluster>.s2.eu.hivemq.cloud"
#define MQTT_USER      "<user>"
#define MQTT_PASSWORD  "<password>"
```

In the app, broker host, user and password start from `secrets.dart` and the topic starts as `rastreador`. Host, user, topic, radius, alert service, phone, alert key (CallMeBot), chat id (Telegram) and map service changed on screen are **saved on the device** (`shared_preferences`). The **broker password is never written**: it always comes from `secrets.dart` and, if changed on screen, lasts only while the app runs.

App **user accounts** (sign-in) are local to each phone, stored in SQLite with PBKDF2-protected passwords (section 6.13); they are unrelated to the MQTT broker user.

---

## 8. Operation

### 8.1 One-time preparation

1. In HiveMQ Cloud, create (or reuse) the cluster and a user allowed to publish and subscribe to `rastreador`, `rastreador/ack` and `firstAttemptConnection`.
2. Fill in `secrets.h` and `secrets.dart` (section 7).
3. Insert a SIM with an active data plan (Vivo, TIM or Claro) and no PIN.
4. Flash the firmware (5.14) and install the app (6.14).

### 8.2 Daily use

1. Power the device where it can see the sky (the first fix may take a few minutes).
2. On the serial monitor (optional), check `4G connection up on <carrier>` (or `Wi-Fi connected`), `MQTT(S) connected to HiveMQ Cloud` (or `Wi-Fi MQTT connected`) and later `GPS has valid coordinates`.
3. Open the app; the first time, tap **Criar conta** (afterwards the session is remembered).
4. In **Configurações**, check the broker and topic, set the **radius**, choose the **alert service**, fill in its fields (e.g. phone with country code) and tap **Enviar teste**.
5. Tap **CONECTAR**: the button shows a spinner and the state turns **ONLINE**.
6. The first position becomes the geofence center; use the flag button to move it.
7. Keep the app open: when the animal leaves the area or there is no data for 60 s, the banner appears and the alert goes out through the chosen service.

### 8.3 Quick test without the device

With any MQTT client (e.g. the HiveMQ Cloud *Web Client*), publish to `rastreador`:

```
latitude: -7.5612345, longitude: -35.0012345
```

The point shows up on the map. Publishing a coordinate farther than the radius triggers the leave-the-area alert. Publishing `ligarLed` turns the board LED on and returns an ACK on `rastreador/ack`. Publishing `statusRede` returns the network report on `rastreador/status`.

---

## 9. Troubleshooting

| Symptom / serial message | Likely cause | What to do |
|---|---|---|
| `AutoBaud failed` | modem unpowered or wrong board in `utilities.h` | check the board selection and power; restart |
| `SIM not available at boot` | SIM missing, loose or PIN-locked | reseat the SIM; remove the PIN on a phone |
| repeated `No signal yet (CSQ=99)` | no cellular signal, antenna unplugged or a band the modem does not support | check the LTE antenna; the A7670**E** has no 700 MHz (B28), the main rural band in Brazil – prefer the A7670**SA**; send `statusRede` to see what was detected |
| `Network registration failed before APN ...` | no carrier coverage | the device falls back to Wi-Fi; check coverage with `statusRede` |
| `Unknown SIM carrier` | SIM from a carrier not in `cfg::kApns` | add its MCC+MNC and APN to `cfg::kApns` |
| `gprsConnect() failed` | wrong APN or plan without data | check the plan; adjust `cfg::kApns` for another carrier |
| `Certificate upload failed` / `Root CA unavailable in the modem` | certificate could not be stored | restart; the firmware retries |
| `CMQTTCONNECT returned an error` / `Wi-Fi MQTT failed. rc=...` | wrong broker credentials or address | check `secrets.h` and the HiveMQ user |
| `GNSS on, but no valid coordinates yet` | no fix | move to an open area; the cycle tries for ~5 min |
| App stays **OFFLINE** | wrong connection data or no internet | check host, user and password; read the snackbar message |
| **CONECTAR** button blocked | already connecting or connected | wait; to change the broker, tap **DESCONECTAR** first |
| App receives no positions | topic differs from the device topic | use `rastreador` |
| WhatsApp does not open | empty phone or missing country code | enter the full number, e.g. `5581999999999` |
| "Sem permissão de SMS" | the SMS permission was denied | allow it in Android Settings → Apps → BoviTrace → Permissions → SMS; meanwhile the SMS app opens with the message |
| "O SMS não foi enviado" | no SIM, no signal or no credit | check the phone's SIM and plan |
| "Chave do CallMeBot inválida" | wrong or missing activation | activate CallMeBot again and paste the new key |
| Telegram: "chat not found" / "Nenhuma mensagem encontrada" | the recipient never wrote to the bot | send /start to the bot and tap **Detectar** |
| Telegram or WhatsApp Cloud API greyed out | credentials missing in `secrets.dart` | fill them in and rebuild the app |
| Map falls back to OpenStreetMap | chosen service has no key | set the key in `secrets.dart` and in the provider (6.10) |
| Forgot the app account password | accounts are local, no recovery | clear the app data (Android Settings → Apps → BoviTrace → Storage) and create a new account |

Useful AT commands for manual diagnostics are in `dispositivo/rastreador/readme.md`.

---

## 10. Known limitations

- **Alerts need the app open** – except **SMS by the tracker**, which the device checks and sends by itself. The other services run in the app; there is no server or background service yet.
- **WhatsApp Cloud API token inside the app:** acceptable for the prototype; for production, move that service to a server and keep the token there.
- **CallMeBot** is free but not official and does not guarantee delivery; use it for tests and classes.
- **Device SMS:** plain ASCII, one SMS (160 characters); sent only with cellular registration. The "no data for 60 s" alert still comes only from the app (a silent device cannot warn).
- **Broker access = alert control:** anyone with the HiveMQ credentials can change `rastreador/config` or publish positions (and trigger SMS); keep the credentials private.
- **No dedicated tamper sensor:** tampering is inferred from the lack of data (60 s).
- **One tracker at a time:** the app follows one topic; there is no route history.
- **Offline threshold vs. device cadence:** the app's 60 s threshold is close to the publishing interval (~60 s + fix time), which may cause false offline alerts when the fix is slow.
- **Power:** the firmware does not read the battery nor uses power-saving modes; GNSS is powered up every cycle.
- **Legacy outputs:** `ligarMotor`/`ligarLed` (GPIO 17 and 33) come from a previous project and have no tracking function.
- **App identity:** the Android package is still `com.example.app`.
- **Local accounts:** app accounts exist only on the phone, with no sync or password recovery.
- **Manual connection:** the app does not connect to the broker automatically on launch.
- **Broker:** the **HiveMQ Cloud Serverless** plan used by the prototype will be **retired by HiveMQ on December 31, 2026**; migrate to another MQTT broker and update `secrets.h` and `secrets.dart`.

---

## 11. Next steps

1. **Second stage:** adapt the device into an ear tag and fit it to the animal with specialized technical staff.
2. Server that monitors 24 h and sends the other alerts with the same `AlertService` contract; a dedicated tamper sensor.
3. Battery reading (`BOARD_BAT_ADC_PIN` on the T-A7670) and power saving, for autonomy tests.
4. 3D-printed enclosure and replication on the T-A7670SA boards.
5. App with several animals, route history and background notifications.
6. MQTT broker migration (HiveMQ Cloud Serverless ends on December 31, 2026).
7. Field tests with local farmers.

---

## 12. Maintaining this documentation

This README and the [User Manual](USER_MANUAL.md) describe the code **exactly as published** in this repository. Every change to the firmware (`dispositivo/`) or the app (`aplicativo/`) must come with the matching update of both documents – topics, message formats, pins, timings, screens, alert behavior and limitations. Documentation and code are written in American English; user-facing app texts, MQTT topic names and command names stay in Portuguese.

### Version history

| Version | Date | Changes |
|---|---|---|
| v1 | 04/2026 | single-file firmware (4G/Wi-Fi, MQTT, GNSS) and single-screen app |
| v2 | 12/2026 | layered firmware (`src/`); app split into packages with `flutter_bloc`; provider-agnostic map (`MapProvider`, OpenStreetMap default with attribution); settings stored on the device; broker password masked in the modem log; Android build updated (Gradle 9.3.1, AGP 9.1.0, Kotlin 2.4.0) |
| v3 | 12/2026 | app redesign with an in-house design system and motion design (original Lottie, Material Motion, micro-interactions); native and animated splash; local sign-in/register in SQLite with PBKDF2; full-screen map, draggable sheet, animated marker and alert banner; full-page settings; connection spinner, connected guard and unique client ID |
| v3.1 | 12/2026 | app reorganized into `lib/app/{core,domain,data,presentation}` with one isolated module per screen (`PageModule`), `get_it` injection and `go_router` navigation; architecture and screen-removal checks; firmware reorganized into `src/{core,domain,data}` with use cases depending only on contracts (new `ISimMonitor`); all code, logs (including ACK details) and documentation in American English; 59 tests |
| v3.2 | 12/2026 | selectable alert service through the `AlertService` contract and `AlertServiceRegistry`: WhatsApp (open chat), CallMeBot, WhatsApp Cloud API (Meta), Telegram bot and SMS through the phone's SIM (native Android channel); **Enviar teste** and Telegram chat detection in the settings; 80 tests |
| v3.3 | 12/2026 | firmware: APN chosen from the SIM IMSI (no more trying every carrier), Claro APN updated to `claro.com.br`, registration wait of 120 s with the radio restarted only after 60 s without signal; new `statusRede` command with the network report on `rastreador/status` |
| v3.4 | 12/2026 | SMS sent by the device through its own SIM: 4G-connected notice, geofence alert checked by the device with its GPS (works with the app closed) and test SMS; recipient and geofence handed over by the app, retained on `rastreador/config` (nothing stored on the board); positions on the topic go through the device's geofence (simulation); no MQTT reception lost over 4G (bytes read by other AT commands reach the parser; receptions queued); app: **SMS pelo rastreador** service, `DeviceConfigSync` and notices for the device's SMS; 86 tests |

---

**Project:** AgroLab CRIA – Maker Lab for Smart Technologies Applied to Agribusiness Security · FACEPE ARC-0632-1.03/26 · FACEPE Call No. 19/2026 – CRIA Spaces
**Institution:** Escola Técnica Estadual Aderico Alves de Vasconcelos (ETEAAV) – Goiana, Pernambuco, Brazil
**Coordinator:** Prof. Danilo Monteiro Souza
