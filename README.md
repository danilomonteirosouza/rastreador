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
| **Communication** | An **MQTT broker** with TLS and user/password – HiveMQ Cloud by default; EMQX Cloud, Mosquitto or any compatible broker can replace it from the app (6.6) | Carries positions, presence, commands, acknowledgments and the configuration of every board; by default it also keeps the shared herd register (6.8) |
| **Application** | **Flutter** app (Android and iOS) | Map with the whole herd, named areas (pastures), teams with their own phone, profiles (Admin, Gestor, Funcionário), outputs of each board, alerts (in-app banner plus a selectable service) and everything the boards need, sent over the air |

**1 or N boards, one firmware.** Every board runs the **same firmware**: it takes its identity from the chip (`deviceIdFromChip()`, 12 hex digits) and talks on its own topics, `rastreador/<id>/…`. A new board shows up in the app as **"Nova placa encontrada"**; the manager adds it to the herd (name, color, area, team). Nothing is programmed per board and, after the first flashing, **nothing needs to be done on the animal**: broker, Wi-Fi, APN, SMS recipients, area and outputs are all sent by the app over MQTT.

Flow in short: each board reads its GNSS in ~1-minute cycles → publishes `{"lat":…,"lng":…}` on `rastreador/<id>/pos` → the app shows it on the map, checks it against the animal's area and raises alerts; the board itself also checks its area and sends the SMS alerts through its own SIM to the team's phone and the supervision phones, even with the app closed.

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
        BROKER["MQTT broker (HiveMQ by default)<br/>TLS :8883 · user/password<br/>+ shared register (_registro)"]
    end

    subgraph PHONE["Farmer's phone"]
        APP["Flutter app v4<br/>(Clean Architecture)"]
        MAP["Map service (MapProvider)<br/>default: OpenStreetMap"]
        DB["SQLite<br/>(accounts, herd cache)"]
        WA["Alert service (AlertService)<br/>WhatsApp · CallMeBot · Meta<br/>Telegram · SMS"]
        APP --> MAP
        APP --> DB
        APP --> WA
    end

    MODEM -- "4G: native modem MQTT(S) client<br/>(AT+CMQTT*, QoS 1)" --> BROKER
    WIFI -- "Wi-Fi: PubSubClient + WiFiClientSecure<br/>(QoS 0)" --> BROKER
    BROKER -- "rastreador/+/info · status · pos · ack · net · ports<br/>rastreador/_registro/#" --> APP
    APP -- "rastreador/<id>/cmd · config · setup · outputs" --> BROKER
```

### 2.2 From a position to an alert

```mermaid
sequenceDiagram
    autonumber
    participant G as GNSS (A7670E)
    participant F as Firmware (ESP32)
    participant B as MQTT broker
    participant A as App
    participant P as Phones (team + supervision)

    A->>B: rastreador/<id>/config (retained)<br/>name, area, fence, SMS recipients
    B->>F: config (on every connection)
    loop every ~60 s
        F->>G: AT+CGNSSINFO
        G-->>F: lat, lon
        F->>B: rastreador/<id>/pos {"lat":..,"lng":..}
        B->>A: position of that animal
        F->>F: inside the area?
    end
    alt left the area
        F->>P: SMS "BoviTrace ALERTA: Mimosa saiu de Pasto 1 ..." (own SIM)
        F->>B: rastreador/<id>/ack {"cmd":"sms","detail":"geofence alert sent to ***4051, ***3033"}
        A->>A: red marker, banner and alert through the chosen service
    end
    Note over A: no position for 3 min, or the broker publishes the board's<br/>last will {"online":false}: "Sem sinal"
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
├── ferramentas/
│   └── sim_rebanho.py                ← herd simulator (N virtual boards, v4 protocol)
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
| Service | any MQTT 3.1.1 broker with TLS and user/password and free topics: **HiveMQ Cloud** (default), **EMQX Cloud**, **Mosquitto** (own server) – switched from the app, boards included (6.6) |
| Port | **8883** (MQTT over TLS) by default; port and TLS are configurable (TLS off only on a private network) |
| Authentication | broker user and password: `secrets.h` / `secrets.dart` are only the factory defaults; afterwards the app sends them to the boards (5.16) |
| Root certificates | a bundle of 6 roots from the Mozilla list (ISRG X1/X2, DigiCert G2, Amazon CA 1, GTS R1, USERTrust RSA) embedded in the firmware, or a certificate sent by the app (5.18) |
| Not compatible | brokers that require a certificate per device or fixed topics (AWS IoT Core, Azure IoT Hub/Event Grid); Google Cloud IoT Core was shut down in 2023 |

### 4.2 Topics

Every board uses `rastreador/<id>/<channel>`, where `<id>` is its chip id (12 lowercase hex digits, e.g. `c82e183cf3c4`). The root `rastreador` is fixed in the firmware.

| Channel | Direction | Retained | Content |
|---|---|---|---|
| `info` | board → app | yes | `{"id","model","fw"}` – published on every connection |
| `status` | board → app | yes | `{"online":true,"id","net","fw"}` on connection; **last will** `{"online":false,"id"}` published by the broker when the board drops |
| `pos` | board → app (and board) | no | `{"lat":-7.5806470,"lng":-35.0514603}` – 7 decimals; the board also checks positions published here (simulation) |
| `cmd` | app → board | no | command text: `ligarLed`, `desligarLed`, `ligarSirene:10` (output on for 10 s), `statusRede`, `testeSms` |
| `ack` | board → app | no | acknowledgments of commands, SMS and setups (JSON) |
| `net` | board → app | no | network report, answer to `statusRede` |
| `config` | app → board | yes | animal name, area name, fence and SMS recipients (5.15) |
| `setup` | app → board | yes, until confirmed | broker, Wi-Fi and APN (5.16); the app clears it once the board confirms |
| `outputs` | app → board | yes | the board's output list (5.17) |
| `io` | board → app | yes | `{"LED":false,"Motor":false,"Sirene":true}` – state of every output |
| `ports` | board → app | yes | free, used and reserved GPIOs (5.17) |

Shared register (app ⇄ app, retained, when the data lives on MQTT – 6.8): `rastreador/_registro/{animais,areas,equipes,usuarios}/<id>` and `rastreador/_registro/ajustes/supervisao`.

### 4.3 Message formats

**Acknowledgment** (`ack`):

```json
{"type":"ack","id":"c82e183cf3c4","cmd":"ligarSirene","status":"ok","detail":"Sirene on for 5 s","network":"4G","millis":3483376}
```

| Field | Values |
|---|---|
| `cmd` | the command, `sms` (SMS result) or `setup` (network setup, with `"v"`) |
| `status` | `ok`, `ignored` (unknown command), `failed`, `partial` (SMS reached only some recipients), `applying` / `rolled_back` (setup) |
| `detail` | e.g. `LED on`, `network status published`, `geofence alert sent to ***4051, ***3033`, `could not connect with the new settings; previous settings restored` |
| `network` | `4G`, `WiFi` or `NONE` |

**Board config** (`config`, retained, written by the app – 5.15):

```json
{"name":"Mimosa","area":"Pasto 1","sms_to":["5581999999999","5581988888888"],
 "fence":{"lat":-7.5805141,"lng":-35.0510572,"radius_m":500}}
```

**Network setup** (`setup`, retained until confirmed – 5.16). Only the blocks given are changed; `v` (seconds since 1970) must grow:

```json
{"v":1796578062,
 "mqtt":{"host":"xxxx.emqxsl.com","user":"u","pass":"p","port":8883,"tls":true,"ca":"-----BEGIN CERTIFICATE-----\n..."},
 "wifi":{"ssid":"Fazenda","pass":"..."},
 "apn":{"name":"","user":"","pass":""}}
```

**Outputs** (`outputs`, retained – 5.17):

```json
{"outputs":[{"name":"Sirene","pin":32,"low":false,"on":"ligarSirene","off":"desligarSirene","pulse_s":5}]}
```

**Ports** (`ports`, retained):

```json
{"free":[18,19,21,22,23],
 "used":[{"pin":32,"name":"Sirene","on":false,"low":false,"on_cmd":"ligarSirene","off_cmd":"desligarSirene","pulse_s":5}],
 "reserved":[{"pin":26,"use":"modem TX"}]}
```

**Network report** (`net`, answer to `statusRede`):

```json
{"type":"network_status","id":"c82e183cf3c4","active":"4G",
 "summary":"4G VIVO (APN zap.vivo.com.br): connected. In use: 4G",
 "cellular":{"connected":true,"name":"VIVO","mcc_mnc":"72411","apn":"zap.vivo.com.br","operator":"72411",
             "registration":"REGISTERED_HOME","attempt":"connected","detail":"","signal_dbm":-83,"ip":"100.112.3.9"},
 "wifi":{"connected":false,"name":"Fazenda","attempt":"not_attempted","detail":"","signal_dbm":null,"ip":""},
 "alerts":{"sms_to":"***4051, ***3033","fence":{"lat":-7.5805141,"lng":-35.0510572,"radius_m":500},"outside":false},
 "setup":{"v":1796578063,"broker":"xxxx.s2.eu.hivemq.cloud","wifi":"Fazenda","apn":"auto"},
 "io":{"allowed_pins":[17,18,19,21,22,23,32,33],"outputs":[{"name":"LED","pin":33,"on":false}]},
 "millis":3643365}
```

| Field | Meaning |
|---|---|
| `active` | interface in use: `4G`, `WiFi` or `NONE` |
| `cellular.name` / `mcc_mnc` | carrier of the SIM, from the IMSI (`AT+CIMI`); `apn` used in the last attempt |
| `cellular.registration` / `attempt` / `detail` | registration state and why 4G failed, when it did |
| `alerts` | SMS recipients (masked), fence and whether the last position was outside |
| `setup` | version of the network setup in effect, broker, Wi-Fi and APN |

**Positions accepted by the app** (tried in order – `CompositePositionParser`): JSON `{"lat":…,"lng":…}`, `latitude: <num>, longitude: <num>` and `<lat>,<lng>`. Coordinates outside ±90 / ±180 are discarded.

### 4.4 Quality of service

| Path | QoS |
|---|---|
| Board → broker over 4G (native modem client) | 1 (publish and subscribe) |
| Board → broker over Wi-Fi (PubSubClient) | 0 publish, 1 subscribe |
| App ⇄ broker | 1 (`MqttQos.atLeastOnce`) |

Largest message handled by the board: **6 KB** (a setup with a 3900-byte certificate is ~4.4 KB).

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
| Outputs | 17, 18, 19, 21, 22, 23, 32, 33 | configured from the app (5.17); factory list: **LED** on 33 (active low) and **Motor** on 17 |

**Using the LilyGO T-A7670SA R2** (also purchased by the project): comment out `LILYGO_T_CALL_A7670_V1_0` and uncomment `LILYGO_T_A7670` in `utilities.h`. Pins become:

| Signal | GPIO |
|---|---|
| `MODEM_TX_PIN` / `MODEM_RX_PIN` | 26 / 27 |
| `BOARD_PWRKEY_PIN` | 4 |
| `BOARD_POWERON_PIN` | 12 (must stay high to power the modem; handled by the firmware) |
| `MODEM_RESET_PIN` | 5 (active high) |
| `MODEM_DTR_PIN` | 25 |
| `MODEM_RING_PIN` | 33 – **conflicts with the factory LED output (GPIO 33)**: move that output to a free port from the app |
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
        UC["usecases/<br/>ConnectivityManager · TrackerService · CommandProcessor · SmsAlerts<br/>DevicePresence · RemoteSetup · OutputBank"]
        REPO["repositories/ (contracts)<br/>INetworkLink · IMessageTransport · IPositionProvider<br/>IOutputPort · ISimMonitor · ISmsSender · ISettingsStore"]
        ENT["entities/<br/>DeviceTopics · DeviceSettings · AlertConfig · OutputSpec<br/>GeoPosition · NetworkState · MqttSession"]
    end
    subgraph DATA["src/data"]
        DS["datasources/<br/>ModemAt · SimMonitor · GpioOutputPort · NvsSettingsStore"]
        RP["repositories/<br/>CellularLink · WifiLink · ModemMqttTransport<br/>WifiMqttTransport · A7670Gnss · ModemSmsSender"]
    end
    CORE["src/core<br/>platform (board, device_identity) · config (app_config, root_ca) · logging · utils"]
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
| `core/platform/board.h` · `device_identity.h` | – | TinyGSM modem model, pin map; `deviceIdFromChip()` (12 hex digits from the ESP32 eFuse MAC) |
| `core/config/app_config.h` | `cfg::` | topic root, timings, carriers (`kApns`), limits (`kMaxMqttMessageBytes`); factory defaults from `secrets.h` |
| `core/config/root_ca.*` | `kRootCa` | bundle of 6 root certificates (5.18) |
| `core/logging/logger.*` | `ILogger`, `SerialLogger` | `[millis ms] [INFO/OK/WARN/ERROR]` serial log |
| `core/utils/` | `PriorityWindow`, `json::`, `geo::` | priority window after a command; flat JSON reader (strings, numbers, booleans, string lists); haversine |
| `domain/entities/` | `DeviceTopics`, `DeviceSettings`, `AlertConfig`, `OutputSpec`, `GeoPosition`, `NetworkState`, `MqttSession` | per-board topics; broker/Wi-Fi/APN settings; SMS config; outputs; session (client id, last will, subscriptions) |
| `domain/usecases/connectivity_manager.*` | `ConnectivityManager` | boot (4G or Wi-Fi), supervision every 15 s, failover, `ensureMqtt`, `restartMqtt`/`restartWifi`, unified publishing |
| `domain/usecases/device_presence.h` | `DevicePresence` | MQTT session of the board: `info` + `status` online (retained), last will offline, subscriptions |
| `domain/usecases/tracker_service.*` | `TrackerService` | GNSS state machine and publishing on `pos` |
| `domain/usecases/command_processor.*` | `CommandProcessor` | commands on `cmd` and ACK on `ack` |
| `domain/usecases/sms_alerts.*` | `SmsAlerts` | SMS alerts sent by the board (5.15) |
| `domain/usecases/remote_setup.*` | `RemoteSetup` | broker/Wi-Fi/APN from the app with rollback (5.16) |
| `domain/usecases/output_bank.*` | `OutputBank` | configurable outputs, pulses, `io` and `ports` (5.17) |
| `data/datasources/modem_at.*` | `ModemAt` | reset/PWRKEY, AutoBaud, AT commands; 8 KB receive buffer; hands bytes read during AT commands to the MQTT parser |
| `data/datasources/sim_monitor.*` | `SimMonitor` | `AT+CPIN?` with removal/return debounce |
| `data/datasources/gpio_output_port.h` | `GpioOutputPort` | allowed GPIOs and reserved ones (boot, modem) |
| `data/datasources/nvs_settings_store.h` | `NvsSettingsStore` | settings in the ESP32 flash (NVS namespace `bovitrace`) |
| `data/repositories/cellular_link.*` | `CellularLink` | radio setup, registration, carrier from the IMSI, APN (or the one sent by the app), 4G health |
| `data/repositories/wifi_link.*` | `WifiLink` | Wi-Fi (SSID from the settings) and link health |
| `data/repositories/modem_mqtt_transport.*` | `ModemMqttTransport` | native A7670 MQTT(S): certificates, TLS, last will, CONNECT, PUB, SUB, `+CMQTTRX*` reception |
| `data/repositories/wifi_mqtt_transport.*` | `WifiMqttTransport` | PubSubClient over `WiFiClientSecure` (or `WiFiClient` without TLS) |
| `data/repositories/a7670_gnss.*` | `A7670Gnss` | turns GNSS on and parses `AT+CGNSSINFO` |
| `data/repositories/modem_sms_sender.*` | `ModemSmsSender` | SMS in text mode (`AT+CMGF=1`, `AT+CMGS`) |

**Dependency rule:** `domain` includes only `core` and `domain`; `data` implements the domain contracts; only `rastreador.ino` knows the concrete classes. To swap a part (another modem, GPS or transport), implement the matching contract and change only the composition in `rastreador.ino`.

### 5.4 Startup (`setup`)

1. Opens the serial monitor (115200) and logs the board model (`PRODUCT_MODEL_NAME`).
2. Takes its id from the chip (`rastreador/<id>/…`), turns every output off (`OutputBank::begin()`, factory list until the app sends one) and loads the settings saved from the app (NVS; `secrets.h` values until the first remote setup). Then `ModemAt::setupPins()`: modem power pin when present (`BOARD_POWERON_PIN`), reset, PWRKEY and DTR.
3. `ModemAt::powerOn()`: starts the modem UART at 115200, applies reset (100 ms + 2.6 s), pulses PWRKEY and searches the modem baud rate (`AutoBaud`, 13 rates, 10 tries each).
4. `ConnectivityManager::bootConnect()` waits for the SIM for up to **10 s**:
   - **SIM present:** registers and opens mobile data (5.5); falls back to Wi-Fi on failure;
   - **no SIM:** goes straight to Wi-Fi.
5. Prepares the MQTT client of the active interface and connects to the broker (up to 5 attempts; up to 7 over 4G while it looks for the right root certificate, 5.18).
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

- Station mode (`WIFI_STA`) with the SSID and password sent by the app (`secrets.h` until then);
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
| Root certificates | `AT+CCERTLIST`; each root of the bundle missing from the modem is uploaded as its own file, `bovi_ca0.pem` … `bovi_ca5.pem` (the A7670 takes **one certificate per file**); a certificate from the app goes to `bovi_custom.pem` (5.18) |
| TLS context 0 | `AT+CSSLCFG="sslversion",0,4` · `"authmode",0,1` (server verification) · `"ignorelocaltime",0,1` · `"enableSNI",0,1` · `"cacert",0,"<file in use>"` – skipped when TLS is off |
| Service | `AT+CMQTTSTOP` (cleanup) → `AT+CMQTTSTART` |
| Client 0 | `AT+CMQTTREL=0` → `AT+CMQTTACCQ=0,"<clientId>",1` (SSL client; `0` without TLS) → `AT+CMQTTSSLCFG=0,0` |
| Last will | `AT+CMQTTWILLTOPIC` / `AT+CMQTTWILLMSG` = `rastreador/<id>/status` `{"online":false,"id":…}` (the A7670 has no retain flag for the will) |
| Connection | `AT+CMQTTCONNECT=0,"tcp://<server>:<port>",60,1,"<user>","<password>"` – 60 s keep-alive, clean session; success = `+CMQTTCONNECT: 0,0`; on failure the next attempt uses the next root certificate |
| Publish | `AT+CMQTTTOPIC` → `AT+CMQTTPAYLOAD` → `AT+CMQTTPUB=0,1,60,0` (QoS 1, not retained); success = `+CMQTTPUB: 0,0` |
| Subscribe | `AT+CMQTTSUBTOPIC=0,<len>,1` → `AT+CMQTTSUB=0`; success = `+CMQTTSUB: 0,0` |
| Reception | unsolicited `+CMQTTRXSTART` → `+CMQTTRXTOPIC` → `+CMQTTRXPAYLOAD` → `+CMQTTRXEND`, assembled in `ModemMqttTransport::processLine` and queued; the queue is delivered from the main loop. Bytes read while other AT commands run (flushes, answers, `waitResult`) are handed to the same parser (`ModemAt::setUrcSink`), so no reception is lost – e.g. the retained config that arrives right after `SUBACK` |
| Drop | `+CMQTTDISC` marks the session as disconnected; `ConnectivityManager::ensureMqtt` reconnects |
| Shutdown | `AT+CMQTTDISC=0,120` → `AT+CMQTTREL=0` → `AT+CMQTTSTOP` |

- **Client ID:** `bovitrace-<id>` (unique per board).
- **On connect** (`DevicePresence`, same on Wi-Fi): publishes `info`, `status` online, `io` and `ports` (retained) and subscribes to its `cmd`, `config`, `setup`, `outputs` and `pos`.
- **Large messages:** lines up to 6 KB are assembled (`kMaxMqttMessageBytes`) and the UART buffer is 8 KB, so a setup with a certificate arriving while the board sends an SMS is not lost.
- **Password out of the log:** the serial monitor shows `AT+CMQTTCONNECT` with the password masked (`********`); the command sent to the modem is unchanged.

### 5.9 MQTT over Wi-Fi

- `PubSubClient` over `WiFiClientSecure` with the certificate bundle (`setCACert(kRootCa)`; mbedTLS takes the whole bundle) or the certificate from the app; `WiFiClient` when TLS is off;
- same server, port, credentials, client ID and last will (retained) as 4G;
- up to 5 attempts per connection; the client `loop()` runs at several points of the main loop and during modem waits (`ConnectivityManager::serviceTransport`);
- 6 KB message buffer (`WifiMqttTransport`).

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
    Publish --> Idle: publishes to rastreador/<id>/pos
```

- **Reading:** `AT+CGNSSINFO`. The answer is comma-separated; fields **5** (latitude), **6** (N/S), **7** (longitude) and **8** (E/W) are used, in decimal degrees. South and west become negative. Empty readings or `0,0` are discarded.
- **Cadence:** a cycle starts every 60 s (from the start of the previous one) once the previous cycle is over. Since GNSS is powered up every cycle with a 30 s initial wait, a position is published at least 30 s after the cycle starts; the usual interval is ~60 s and grows when the fix takes longer.
- **Non-blocking:** the state machine advances on every `loop` pass without blocking supervision or MQTT.

### 5.11 Remote commands

Text received on `rastreador/<id>/cmd` (command names are protocol values):

| Command (payload) | Action | ACK |
|---|---|---|
| `<on>` / `<off>` of an output, e.g. `ligarLed`, `desligarSirene` | output on/off (5.17) | `ok`, `detail: LED on` |
| `<on>:<seconds>`, e.g. `ligarSirene:10` | output on for that time, then off by itself | `ok`, `detail: Sirene on for 10 s` |
| `statusRede` | publishes the network report on `net` (4.3) | `ok`, `detail: network status published` |
| `testeSms` | queues a test SMS to every recipient (5.15) | then an `sms` ACK |
| anything else | none | `ignored` |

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

The board sends SMS through its own SIM (Vivo, TIM or Claro), **without the app having to stay open**, to **every recipient** in its config (up to 4: the team's phone – or the general one when the animal has no team – plus the supervision phones; 6.9):

| When | SMS text (plain ASCII, up to 160 characters) |
|---|---|
| 4G comes up (once per boot) | `BoviTrace: Mimosa conectado ao 4G VIVO (sinal -87 dBm).` |
| a position falls outside its area (once per exit; re-armed when it comes back) | `BoviTrace ALERTA: Mimosa saiu de Pasto 1. Dist 1013 m (raio 500 m). https://maps.google.com/?q=<lat>,<lng>` |
| its config changes while running (not the copy delivered at boot) | `BoviTrace: config de Mimosa atualizada. Alertas para 2 numeros; area Pasto 1 (raio 500 m).` |
| a network setup is applied, saved or rolled back (5.16) | `BoviTrace: Mimosa config v… ativa. Broker …, Wi-Fi …, APN auto.` |
| `testeSms` | `BoviTrace: teste de SMS de Mimosa.` |

- **Nothing stored on the board:** the app publishes name, area, fence and recipients **retained** on `rastreador/<id>/config`; the broker hands it over on every connection and the board keeps it in memory. Changing a team's phone or the supervision list in the app is enough.
- **Positions checked:** every GPS fix and every position received on its `pos` topic (publishing a position outside the area simulates an exit).
- **Sending:** from the main loop, only with cellular registration; each recipient **once** – a retry (up to 5, 60 s apart) goes only to those that did not get it. Result on `ack` (`cmd: sms`): `ok`, `partial` (some recipients) or `failed`, with the numbers masked (`***4051, ***3033`).

### 5.16 Network settings from the app (remote setup)

Broker (host, port, user, password, TLS, certificate), Wi-Fi and APN are sent by the app on `rastreador/<id>/setup` (retained) and kept in the board flash (NVS). `secrets.h` is only the factory default.

1. The board ignores a version `v` it already applied or one that already failed (`failedVersion`, kept in NVS, so a retained copy is never retried).
2. Changes that do not affect the connection in use are **saved** (`ok`, "saved (used on the next Wi-Fi/4G connection)").
3. Otherwise it answers `applying`, reconnects with the new settings and, once connected, saves them and answers `ok` – on the **new** broker when the broker changed.
4. **Safety net:** if it cannot connect within **2 minutes**, it restores the previous settings, reconnects and answers `rolled_back`.
5. Every result is also sent by SMS (5.15). The app clears the retained setup once the board confirms (it holds passwords).

### 5.17 Outputs and ports

Relays, sirens, LEDs… are connected **once** to free GPIOs and then configured from the app:

- Allowed GPIOs: **17, 18, 19, 21, 22, 23, 32, 33**; the others are reserved (boot strapping, modem UART, PWRKEY, reset…) and refused.
- Up to **8 outputs**, each with name, pin, active-low (relay modules), on/off commands and an optional automatic shutoff (`pulse_s`).
- The list comes retained on `outputs`; the board validates it and reports `io` (state) and `ports` (free, used and reserved GPIOs) – the app shows this map per board.
- Factory list (until the app sends one): **LED** on GPIO 33 (active low) and **Motor** on GPIO 17. Every output starts off.

### 5.18 Certificates

- The firmware carries 6 root certificates (Mozilla list via `certifi` 2026.11.20): **ISRG Root X1** and **X2** (Let's Encrypt – HiveMQ Cloud, most self-hosted brokers), **DigiCert Global Root G2**, **Amazon Root CA 1**, **GTS Root R1** and **USERTrust RSA**.
- Over Wi-Fi the whole bundle is used at once. Over 4G each root is a modem file; the board starts with the root that worked last and, when a connection fails, tries the next one (every root at least once per connection round).
- A broker with its own authority: the app sends the root certificate (PEM, up to 3900 bytes) with the setup (`mqtt.ca`); it replaces the bundle until the app sends `"ca":""`.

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
| `mqtt_client` | MQTT client (TLS, own certificate optional) |
| `flutter_secure_storage` | broker password and cloud key encrypted with the Android Keystore / iOS Keychain |
| `flutter_map` / `latlong2` | tile map engine (used by the default provider) |
| `sqflite` / `path` | local **SQLite** databases: accounts/session and the herd cache (animals, areas, teams) |
| `crypto` | HMAC-SHA256 for PBKDF2 password hashing |
| `shared_preferences` | settings stored on the device |
| `lottie` | vector animations (4 original project animations) |
| `flutter_animate` / `animations` | motion design: staggered entrances, micro-interactions, Material Motion transitions |
| `flutter_native_splash` | native splash (Android 12+ and earlier, iOS) |
| `http` | alert service APIs (CallMeBot, Telegram, WhatsApp Cloud API) and the cloud register (own API, Firebase, Supabase) |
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
| `core/constants` | `AppConstants` (topic root, 500 m default radius, **3 min** offline threshold, 15 s monitor tick, herd database), `StorageKeys` |
| `core/errors` | `Result`, `Success`, `Failure` |
| `core/logging` · `core/time` | `Logger` (`ConsoleLogger`, `SilentLogger`) · `Clock` |
| `core/utils` | `GeoMath` (haversine), `TextValidators` (name, e-mail, password, strength), `PhoneNumber`, `SmsText` (plain-ASCII single SMS) |
| `core/modules` | `PageModule` – the screen contract |
| `domain/entities` | `herd.dart` (`Tracker`, `Area`, `Team`, `UserAccess`, `OutputSpec`, `PortMap`, `DeviceInfo`, `TrackerLive`), `DeviceMessage` (info, status, position, ack, network report, ports), `NetworkReport`, `DeviceConfig`, `AppSettings` (`AppRole`, `DataSource`), `BrokerConfig`, `server_presets.dart` (`BrokerPreset`, `CloudProvider`), `CloudRegistryConfig`, `TrackerEvent`, `GeoPoint`, `Geofence`, `User`, `AlertRecipient`, `DeviceAck` |
| `domain/repositories` | contracts: `TelemetryRepository` (+ `TelemetryRepositoryFactory`), `HerdRepository`, `HerdRegistry` (+ `RegistryChange`, `HerdRegistryOnBroker`, `CloudRegistryChecker`), `AuthRepository`, `SettingsRepository`, `AlertService`, `PasswordHasher` |
| `domain/services` | `HerdMonitor` (area exits, returns and silence of every animal), `PositionParser` strategies, `AlertServiceRegistry` |
| `domain/usecases` | `herd/` (load/save/remove animals, areas, teams; test the cloud register) · `telemetry/` (connect, disconnect, watch, send command, publish outputs, publish setup, follow devices) · `alerts/` (notify, test alert, discover chat, publish device config, message formatter) · `auth/` · `settings/` |
| `data/datasources` | `local/` (SQLite users/session and herd, shared_preferences, `SecretStore` – encrypted) · `remote/` (MQTT client factory) · `device/` (SMS through the phone's SIM) |
| `data/models` | `UserModel`, `SettingsModel`, `HerdJson` (register records) |
| `data/repositories` | `MqttTelemetryRepository`, `SqliteHerdRepository`, `MqttHerdRegistry`, `CloudHerdRegistry` (own API, Firebase and Supabase backends), `SwitchableHerdRegistry`, `LocalAuthRepository`, `PrefsSettingsRepository` |
| `data/services` | `Pbkdf2PasswordHasher`; `alerts/` – the six `AlertService` implementations (6.10) |
| `presentation/di` | `injection.dart` – the **global** injection |
| `presentation/navigation` | `Routes`, `AppRouter` (GoRouter), `AppNavigator` (safe navigation) |
| `presentation/services` | app-wide services: `AuthSession`, `SettingsStore`, `TelemetrySession` (connection), `HerdSession` (the herd: animals, live data, areas, teams, users, supervision, outputs, events), `AccessSync` (profile of the signed-in person), `AlertDispatcher`, `DeviceConfigSync` (config of every board), `ServerMigration` (server switch) |
| `presentation/shared` | design system: `theme/`, `animations/`, `map/` (`MapScene` with every animal and area), `herd/` (side menu, animal marker, tile, sheet and form), `widgets/` |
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
├── home_controller.dart   Cubit: banner, selected animal, focus and "fit the herd"
├── home_page.dart
└── widgets/               map_layer, top_bar (☰), herd_panel, connect_cta,
                           alert_banner, connection_pill
```

The global injection (`presentation/di/injection.dart`) registers core, data, use cases and the app-wide services, then calls `register` on every module of the list:

```dart
const List<PageModule> appModules = [
  SplashModule(), LoginModule(), RegisterModule(), HomeModule(), SettingsModule(),
  HerdModule(), CommandsModule(), TeamsModule(), AreasModule(),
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
    SP -- "remembered session" --> H["/home<br/>(map of the herd)"]
    SP -- "no session" --> L["/login"]
    L -- "Criar conta" --> R["/register"]
    R -- "success animation" --> H
    L -- "sign in" --> H
    H -- "side menu" --> M["/herd · /commands · /teams · /areas"]
    H -- "side menu" --> C["/settings"]
    C -- "Sair da conta" --> L
```

- `AppRouter` builds the `GoRouter` from the routes declared by the modules.
- `redirect`: without a session, private routes go to `/login`; with a session, `/login` and `/register` go to `/home` (when those screens exist).
- Transitions (`BoviTransitions`): *fade through* (splash → login → home), horizontal *shared axis* (login ⇄ register and the menu screens) and vertical *shared axis* (home → settings).
- The side menu (`AppDrawer`, ☰) shows only what the profile may use (6.9) and what exists (`context.canOpen`).
- Screens call `context.goTo(Routes.home)` / `context.pushTo(Routes.settings)`; buttons that lead to a missing screen are hidden (`context.canOpen`).

### 6.5 Dependency injection (get_it)

| Registered in | What |
|---|---|
| Global (`presentation/di/injection.dart`) | `Logger`, `Clock`; data sources and repositories (MQTT, herd SQLite, registers, `SecretStore`); `TelemetryRepositoryFactory` (second connection for the server switch) and `HerdRegistryOnBroker`; `HerdMonitor`; every use case; app-wide services (`SettingsStore`, `AuthSession`, `TelemetrySession`, `HerdSession`, `AccessSync`, `AlertDispatcher`, `DeviceConfigSync`), `AlertServiceRegistry`, `MapProviderRegistry`, `AppNavigator`, `AppRouter` |
| Per screen (`<screen>_injection.dart`) | the screen controller (`registerFactory`), created when the route is opened and closed with it |

### 6.6 MQTT connection and server switch

| Parameter | Value |
|---|---|
| Implementation | `MqttTelemetryRepository` (`mqtt_client`) |
| Security | TLS with the phone's authorities, plus the broker's own certificate when given; TLS off only for a private-network broker |
| Keep-alive / timeout | 20 s / 10 s, with a hard limit of 20 s for the whole connection (an address that does not resolve no longer hangs) |
| Client ID | `<user>-app-<random code>` |
| Subscriptions | `rastreador/+/{info,status,pos,ack,net,ports}` (an employee: only the boards of the team) and `rastreador/_registro/#` |

- **Connecting** blocks the button (spinner); while **connected** only disconnecting is allowed. The "Sem conexão" card on the map connects directly with the saved server, for every profile.
- **Broker password and cloud key** are kept **encrypted** on the phone (`flutter_secure_storage`); a password equal to the one in `secrets.dart` is not stored, so a new build's default applies.

**Server switch** (Ajustes → Servidor → **Trocar de servidor**, Admin). Ready-made settings (`BrokerPreset`) tell where each value is in the provider's console: **HiveMQ Cloud**, **EMQX Cloud**, **Mosquitto / servidor próprio** (root certificate optional) and **Outro broker MQTT** (TLS can be turned off). `ServerMigration` then moves the app **and the boards** without touching the animals:

1. connects to the new server with a second client – a wrong address, password or certificate stops here and **nothing changes**;
2. copies the shared register and every board's `config` and `outputs` to it;
3. sends the new broker (`setup`, retained) to the boards over the current server and waits up to **4 min** for every **online** board to show up on the new server (any message from it);
4. only then clears the old setups (they hold the new password) and switches the app.

If an online board reports `failed`/`rolled_back` or does not arrive, the switch is **undone**: boards already on the new server are sent back (not retained), pending setups are cleared and the app stays where it was. Offline boards keep the retained setup on the old server and move when they come back. The 4-min wait is longer than the board's 2-min safety net, so every board has decided when it ends.

### 6.7 The herd: animals, areas and monitoring

- **Discovery:** any board publishing `info`/`status` that is not in the herd shows up as **"Nova placa encontrada"** (manager/Admin). **Adicionar** opens a form: name, color and area (an existing one, or a **new area here** from the board's position, with name and radius).
- **Areas (pastures):** name, center and radius (50 m–5 km); the center comes from an animal's position. Each animal belongs to at most one area.
- **Monitoring** (`HerdMonitor`, domain): one `LeftGeofence` per exit and `ReturnedToGeofence` per return, per animal; `TrackerOffline` after **3 min** without positions or when the broker publishes the board's last will. Events carry the animal and area names.
- **Status of an animal:** *Na área*, *Fora da área*, *Sem sinal*, *Aguardando posição*; *Conectada* (online, no position yet) and *Sem área*.
- **Commands:** outputs per board (Comandos), `statusRede` (the report shows up on the animal's sheet: carrier, APN, signal, Wi-Fi, SMS recipients, server) and `testeSms`.

### 6.8 Shared register and where the data lives

Animals, areas, teams, users and the supervision phones are shared by every phone through a `HerdRegistry`, chosen in Ajustes → Servidor → **Onde ficam os dados do rebanho** (Admin):

| Option | How | Setup |
|---|---|---|
| **No MQTT** (default) | retained records on `rastreador/_registro/<kind>/<id>` | none |
| **Nuvem – API própria** | `GET {base}/herd` → `{"animais":[..],"areas":[..],"equipes":[..],"usuarios":[..],"ajustes":[..]}`; `PUT`/`DELETE {base}/{kind}/{id}`; `Authorization: Bearer <key>` | any server implementing the contract |
| **Nuvem – Firebase Realtime Database** | `{url}/bovitrace/{kind}/{key}.json?auth=<key>` (e-mails stored with `,` in place of `.`) | database URL + database secret or token |
| **Nuvem – Supabase** | table `bovitrace_registro (kind text, id text, data jsonb not null, primary key (kind, id))` through PostgREST (`apikey` + `Bearer`, upsert with `Prefer: resolution=merge-duplicates`) | project URL + API key; create the table in the SQL editor |

**Testar** reads the register with the new settings first; **Copiar o cadastro e usar** switches and copies everything the phone has to the new place. The cloud is polled every 60 s. The boards are not involved: positions and commands always go through MQTT. Each phone also keeps a local SQLite copy, so the herd shows up offline; on every connection the records the register does not have are pushed (first use, offline edits).

### 6.9 Profiles, teams and supervision phones

| Action | Funcionário | Gestor | Admin |
|---|:-:|:-:|:-:|
| Map, herd list, alerts | own team only | all | all |
| Switch outputs, network status, test SMS | ✅ (own team) | ✅ | ✅ |
| Map service, own account | ✅ | ✅ | ✅ |
| Add/edit/remove animals; areas; teams; outputs of the boards | – | ✅ | ✅ |
| Alert service, general phone and **supervision phones** | – | ✅ | ✅ |
| Board network (Wi-Fi, APN), MQTT server and server switch, where the data lives | – | – | ✅ |
| **Users and profiles** | – | – | ✅ |

- **Profiles** come from the shared register (`usuarios`, key = e-mail): `AccessSync` applies the record of the signed-in e-mail. The **first person of an empty register becomes the Admin**; someone not in the list stays as an employee without a team (sees no animals, "Aguardando liberação do administrador") until the Admin adds them. The only Admin cannot be removed or demoted. The password never leaves the person's phone.
- **Teams** (Equipes): name, responsible and phone. Animals join a team by area ("Todos de uma área"), by quantity ("Os próximos animais sem equipe") or by selection in Rebanho. An employee's phone follows only the team's boards (subscriptions per board), which keeps big herds light.
- **Supervision phones** (Ajustes → Alertas, up to 3): receive the SMS of **every** board. Each board gets, over the air, `[team phone (or the general phone), supervision…]`, repeats removed, at most 4 (`DeviceConfig.recipients`). Only manager/Admin phones publish the configs, and only after the register arrived (6 s after connecting), so a board never gets a half-built list.

### 6.10 Alerts (in-app and selectable service)

- `HerdSession` publishes the events of every animal; the home screen shows an **animated banner** with the animal and area names.
- `AlertDispatcher` sends every alert event through `NotifyTrackerEvent`, which picks the service chosen in **Ajustes → Alertas**, checks the fields it requires and calls `AlertService.send`. With **SMS pelo rastreador** the boards send the SMS themselves (5.15) and the app only shows their acknowledgments ("Mimosa: a placa enviou o SMS de alerta (saiu da área) para ***4051, ***3033").
- **Enviar teste** sends a test message through the selected service (for SMS pelo rastreador: `testeSms` to a connected board).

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
| SMS by the tracker – board SIM (`device_sms`) | **every board sends its own SMS** (5.15) to its team's phone (or the general phone) and the supervision phones; the app publishes them with name, area and fence, retained, on `rastreador/<id>/config` (`DeviceConfigSync`); alerts work even with the app closed. "Enviar teste" sends `testeSms` to a connected board. The app does not send these alerts itself (`AlertsSentByDevice`) | general phone; team and supervision phones | per the board SIM plan | none on the board |
| SMS – phone SIM (`sms`) | automatic on Android through `SmsManager` (`MainActivity.kt`, channel `bovitrace/sms`), waiting for the "sent" report of every part; without the `SEND_SMS` permission, or on iPhone, opens the SMS app with the message ready | phone | per the phone's plan | the permission is requested once |

Phone numbers keep digits only and must include the **country and area codes** (e.g. `5581999999999`); services that need it get the `+` prefix (`PhoneNumber.international`). Without the required field the app shows, e.g., "Defina o telefone de notificação para enviar alertas".

**Adding a service** (e-mail, push, another SMS gateway…): implement `AlertService` in `data/services/alerts/` and add it to the `AlertServiceRegistry` list in `presentation/di/injection.dart`. It shows up in the settings automatically.

Messages (user-facing, Portuguese):

```
ALERTA: Mimosa saiu da área Pasto 1.
Localização atual: latitude: ..., longitude: ...
Centro da área: latitude: ..., longitude: ...
Distância do centro: ... m
Raio configurado: ... m
```

```
ALERTA: Mimosa está sem sinal.
Última localização recebida: latitude: ..., longitude: ...
```

### 6.11 Map services (provider-agnostic)

The app does not depend on a specific map service. The contract is the abstract `MapProvider` (`presentation/shared/map`); the screen hands it a `MapScene` (every animal with its color and status, every area, the focused animal, "fit the herd" requests, overlay padding) and the provider draws it.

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

### 6.12 Design system and motion design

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

### 6.13 Screens

| Screen | Content and motion |
|---|---|
| Native splash | `#07111F` background with the brand pin |
| Animated splash | the pin drops (Lottie), the brand appears with a shimmer; the remembered session is restored meanwhile (≥ 2.6 s) |
| Login | animated "aurora" background, Lottie pin, glass card with e-mail and password; the card shakes on error |
| Register | name, e-mail, password with an **animated strength meter**, confirmation; per-field validation; success Lottie at the end |
| Home (Mapa) | **full-screen** map with every animal (colored marker with its name, red when outside, grey without signal) and every area; glass top bar with **☰**, greeting and **ONLINE/CONECTANDO/OFFLINE**; bottom panel with the **new boards** to add, the herd summary (*na área*, *fora*, *sem sinal*), **fit the herd** and **list** buttons; "Sem conexão" card with **Conectar** |
| Rebanho | search by name or board, filters (*Todos*, *Fora da área*, *Sem sinal*, *Sem equipe*), new boards, and **long-press** to select several animals and put them in a team or area; tapping an animal opens its sheet: status, area, team, network, board/firmware, outputs (switches), network report, **Status da rede**, **SMS de teste**, **Editar**, **Remover** |
| Comandos | board selector (opens on a board that reported its ports), **Neste animal / Em todo o rebanho**, the board's outputs with **Ligar/Desligar** (whole herd = every board with the same output), **+** to create an output on a free port (name, port, active-low, automatic shutoff), edit/remove, and the board's port map (free, used, reserved) |
| Equipes | teams with responsible, phone and number of animals; **Nova equipe**; **Adicionar animais** (by area, the next N without a team, or by selection in Rebanho) |
| Áreas | areas with radius and number of animals; **Nova área** (name, radius, center from an animal's position); edit/remove |
| Ajustes | tabs by profile: **Servidor** (MQTT server, connect/disconnect, **Trocar de servidor**, where the data lives), **Placas** (Wi-Fi and APN sent over the air to every board, with each board's confirmation), **Alertas** (supervision phones, service, fields, **Enviar teste**), **Mapa**, **Conta** (own profile, **Usuários e perfis** for the Admin, sign-out) |

### 6.14 Local accounts (SQLite)

- **Where:** `bovitrace.db` (SQLite, `sqflite`) in the app data folder; nothing is sent to servers.
- **Tables:** `users(id, name, email UNIQUE, password_hash, salt, created_at)` and `session(id = 1, user_id, started_at)`.
- **Passwords:** never stored as text; **PBKDF2-HMAC-SHA256** with 60,000 iterations, a random 16-byte salt and constant-time comparison; hashing runs in a separate *isolate*.
- **Rules:** name with 3+ letters; valid, unique e-mail (stored lowercase); password with 8+ characters mixing letters and digits.
- **Sign-in:** the same message ("E-mail ou senha incorretos") for unknown e-mail and wrong password.
- **Session:** remembered until "Sair da conta".

### 6.15 Build, tests and run

```bash
cd aplicativo
cp lib/secrets.example.dart lib/secrets.dart   # and fill it in (section 7)
flutter pub get
flutter analyze                                # static analysis (no issues)
flutter test                                   # 117 tests (unit + architecture)
dart run tool/check_page_removal.dart          # proves every screen can be removed
flutter run                                    # phone connected over USB
flutter build apk --release                    # Android APK
```

Tests (`test/`, same tree as `lib/app`; shared fakes in `test/support/`): `HerdMonitor` rules, output command words, per-board topic parsing, port map, register records, `HerdSession` (discovery, events, register sync, employee scope, whole-herd commands, users and supervision, only-Admin guard, network report, status labels, SMS notices), `AccessSync` profiles, SMS recipients (`DeviceConfig.recipients`), cloud backends (Firebase, Supabase, own API with `MockClient`), network setup JSON, `ServerMigration` (refused server, happy path, rollback, early stop, offline boards), position parsers, every alert service, PBKDF2, local authentication, `TelemetrySession`, Lottie assets, map registry, plus the architecture tests.

**Herd simulator** (`ferramentas/sim_rebanho.py`): N virtual boards speaking the v4 protocol (`info`, `status`, `pos`), some leaving the area or going silent:

```bash
uv run --with paho-mqtt --with truststore python ferramentas/sim_rebanho.py --secrets dispositivo/rastreador/secrets.h --count 20 --leave 2 --offline 1 --duration 1800
uv run --with paho-mqtt --with truststore python ferramentas/sim_rebanho.py --secrets dispositivo/rastreador/secrets.h --count 20 --clean
```

The second line removes the simulator's retained messages.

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

In the app, broker host, user and password start from `secrets.dart` (factory defaults). Everything changed on screen is **saved on the device**: plain values in `shared_preferences`, and the **broker password and the cloud key encrypted** (`flutter_secure_storage`, Android Keystore). On the boards, `secrets.h` is also only the factory default: the app sends broker, Wi-Fi and APN over the air (5.16) and the board keeps them in its flash.

App **user accounts** (sign-in) are local to each phone, stored in SQLite with PBKDF2-protected passwords (section 6.14); they are unrelated to the MQTT broker user.

---

## 8. Operation

### 8.1 One-time preparation

1. Create the MQTT broker (HiveMQ Cloud by default) and a user allowed to publish and subscribe to `rastreador/#`.
2. Fill in `secrets.h` and `secrets.dart` (section 7) – they are only the factory defaults.
3. Flash **the same firmware** on every board (5.14) and insert a SIM with an active data plan (Vivo, TIM or Claro) and no PIN.
4. Install the app (6.15). The first person who signs in and connects becomes the **Admin**.

### 8.2 Daily use

1. Power the boards where they can see the sky (the first fix may take a few minutes).
2. Open the app and tap **Conectar**. New boards show up as **"Nova placa encontrada"**: add each one (name, color, area).
3. Create the **areas** (pastures) and the **teams** (responsible + phone) and put the animals in them (Rebanho: long-press to select several).
4. In **Ajustes → Alertas**, choose **SMS pelo rastreador**, set the general phone and, if wanted, the **supervision phones**; the boards receive their recipients over the air.
5. In **Ajustes → Conta → Usuários e perfis**, add every person who uses the app (e-mail, profile, team).
6. Follow the herd on the map; alerts show up on screen and the boards send the SMS by themselves.

### 8.3 Quick test without boards

Run the herd simulator (6.15), or publish by hand on any MQTT client:

```
rastreador/aa0000000001/info     {"id":"aa0000000001","model":"teste","fw":"4.0.0"}   (retained)
rastreador/aa0000000001/status   {"online":true,"id":"aa0000000001"}                  (retained)
rastreador/aa0000000001/pos      {"lat":-7.5806470,"lng":-35.0514603}
```

The board shows up as new; after adding it, a position farther than its area's radius triggers the alert. On a real board, publishing `ligarLed` on its `cmd` turns the LED on (ACK on `ack`); `statusRede` returns the report on `net`.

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
| `+CMQTTCONNECT: 0,34` with every root certificate | TLS refused: the broker's authority is not in the bundle, or wrong address/port | send the broker's root certificate in the server switch (Mosquitto / Outro broker MQTT) |
| `CMQTTCONNECT returned an error` / `Wi-Fi MQTT failed. rc=...` | wrong broker credentials or address | check the server in the app; a wrong remote setup rolls back by itself in 2 min |
| setup `rolled_back` | the board could not connect with the new settings | check address, password, Wi-Fi or APN and send again |
| `GNSS on, but no valid coordinates yet` | no fix | move to an open area; the cycle tries for ~5 min |
| App stays **OFFLINE** | wrong connection data or no internet | check host, user and password; read the snackbar message |
| **CONECTAR** button blocked | already connecting or connected | wait; to change the broker, tap **DESCONECTAR** first |
| A board does not show up | board offline, or the phone belongs to an employee without that board's team | check its `status`; the Admin sets the employee's team |
| "Aguardando liberação do administrador" | the e-mail is not in the user register | the Admin adds it in Ajustes → Conta → Usuários e perfis |
| Server switch: "O servidor não respondeu" | wrong address or port | check the values in the provider's console; nothing was changed |
| Server switch undone | an online board did not reach the new server | see the board list on the screen; check signal/certificate and try again |
| WhatsApp does not open | empty phone or missing country code | enter the full number, e.g. `5581999999999` |
| "Sem permissão de SMS" | the SMS permission was denied | allow it in Android Settings → Apps → BoviTrace → Permissions → SMS; meanwhile the SMS app opens with the message |
| "O SMS não foi enviado" | no SIM, no signal or no credit | check the phone's SIM and plan |
| "Chave do CallMeBot inválida" | wrong or missing activation | activate CallMeBot again and paste the new key |
| Telegram: "chat not found" / "Nenhuma mensagem encontrada" | the recipient never wrote to the bot | send /start to the bot and tap **Detectar** |
| Telegram or WhatsApp Cloud API greyed out | credentials missing in `secrets.dart` | fill them in and rebuild the app |
| Map falls back to OpenStreetMap | chosen service has no key | set the key in `secrets.dart` and in the provider (6.11) |
| Forgot the app account password | accounts are local, no recovery | clear the app data (Android Settings → Apps → BoviTrace → Storage) and create a new account |

Useful AT commands for manual diagnostics are in `dispositivo/rastreador/readme.md`.

---

## 10. Known limitations

- **Register on MQTT:** anyone with the broker credentials can, technically, change the shared register (and the profiles) outside the app; profiles prevent misuse **in the app**. Full enforcement needs a cloud server that checks permissions (6.8).
- **Brokers:** only brokers with user/password and free topics; AWS IoT Core and Azure need a certificate per device (not supported).
- **Supervision:** up to 4 SMS recipients per board; each recipient is one more SMS on the board's SIM.
- **Alerts through the app's services** (WhatsApp, Telegram…) need the app open; **SMS pelo rastreador** works with it closed. The "sem sinal" alert comes only from the app (a silent board cannot warn).
- **WhatsApp Cloud API token inside the app:** acceptable for the prototype; move it to a server for production.
- **Device SMS:** plain ASCII, one SMS (160 characters); sent only with cellular registration.
- **No dedicated tamper sensor:** tampering is inferred from the lack of data (3 min) or the last will.
- **Scale:** tested with 21 boards (1 real + 20 simulated). For very large herds (thousands of boards), use a dedicated broker plan or cluster and the cloud register; employees already receive only their team's boards.
- **Power:** the firmware does not read the battery nor uses power-saving modes.
- **App identity:** the Android package is still `com.example.app`.
- **Local accounts:** sign-in accounts exist only on each phone (no password recovery); the profile comes from the register by e-mail.
- **Manual connection:** the app does not connect to the broker automatically on launch.
- **Broker plan:** HiveMQ Cloud Serverless is free with limits (connections and traffic); check the plan before scaling.

---

## 11. Next steps

1. **Second stage:** adapt the device into an ear tag and fit it to the animal with specialized technical staff.
2. Cloud server with permission checks (profiles enforced server-side), 24 h monitoring and the app's alerts from the server.
3. Battery reading and power saving, for autonomy tests; route history.
4. 3D-printed enclosure and replication on the T-A7670SA boards.
5. Field tests with local farmers.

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
| v4.0 | 12/2026 | **1 or N boards with one firmware**: identity from the chip, topics per board (`rastreador/<id>/…`), presence with last will; broker, Wi-Fi and APN sent from the app with a 2-min rollback; configurable outputs with automatic shutoff and the board's port map; SMS to up to 4 recipients (team + supervision), retried per recipient; 6 root certificates (one modem file each, rotated on failure) or a certificate from the app; TLS and port configurable; 6 KB messages. App: map with the whole herd, side menu, Rebanho, Comandos, Equipes and Áreas screens; discovery of new boards; profiles Admin/Gestor/Funcionário from a shared register (MQTT, own API, Firebase or Supabase); supervision phones; guided server switch (HiveMQ, EMQX, Mosquitto, other) that moves the boards first and undoes everything if one fails; broker password and cloud key encrypted; network report on the animal's sheet; herd simulator; 117 tests |

---

**Project:** AgroLab CRIA – Maker Lab for Smart Technologies Applied to Agribusiness Security · FACEPE ARC-0632-1.03/26 · FACEPE Call No. 19/2026 – CRIA Spaces
**Institution:** Escola Técnica Estadual Aderico Alves de Vasconcelos (ETEAAV) – Goiana, Pernambuco, Brazil
**Coordinator:** Prof. Danilo Monteiro Souza
