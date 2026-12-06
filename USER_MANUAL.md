# User Manual – BoviTrace

This manual explains how to **build**, **set up**, **use**, **care for** and **replicate** BoviTrace – the cattle tracker developed at AgroLab CRIA, ETE Aderico Alves de Vasconcelos (Goiana, Pernambuco, Brazil), FACEPE project ARC-0632-1.03/26.

For internals (architecture, protocol, timings), see the [technical README](README.md).

> **In this version**, BoviTrace is a **lab-validated prototype**: electronic device, firmware, MQTT server and mobile app. Turning it into an **ear tag** and fitting it to the animal is planned for a second stage, **with the help of specialized technical staff**. Do not attach the current prototype to animals.

> The app screens are in Portuguese (the system is used in Brazil). Button and screen names are quoted here exactly as they appear in the app.

---

## Table of contents

1. [What BoviTrace does](#1-what-bovitrace-does)
2. [Bill of materials](#2-bill-of-materials)
3. [Preparing the computer](#3-preparing-the-computer)
4. [Assembling and flashing the device](#4-assembling-and-flashing-the-device)
5. [Preparing the server (HiveMQ Cloud)](#5-preparing-the-server-hivemq-cloud)
6. [Installing the app](#6-installing-the-app)
7. [Everyday use](#7-everyday-use)
8. [Taking care of the equipment](#8-taking-care-of-the-equipment)
9. [Replicating BoviTrace](#9-replicating-bovitrace)
10. [Common problems](#10-common-problems)
11. [FAQ](#11-faq)

---

## 1. What BoviTrace does

On a phone, BoviTrace shows **where the animal is** and **warns** – on screen and through the service you choose (WhatsApp, Telegram or SMS) – when:

- the animal **leaves the allowed area** (virtual fence with a radius in meters);
- the device **stops transmitting** for more than 60 seconds (turned off, no signal, damaged or tampered with).

How it works:

```
[Device with GPS and 4G] --internet--> [MQTT server in the cloud] --internet--> [Phone app] --> [WhatsApp / Telegram / SMS]
```

The device sends its position about **once a minute**. It uses the **4G** network of Vivo, TIM or Claro and, when 4G is not available, a preconfigured **Wi-Fi** network.

---

## 2. Bill of materials

### 2.1 Per device

| Item | Quantity | Reference price* |
|---|---|---|
| LilyGO board with ESP32 + 4G modem (A7670) + GNSS – **T-Call A7670E** (used in the prototype) or **T-A7670SA R2** | 1 | BRL 499.00 (T-A7670SA R2) |
| 18650 battery (Li-ion, 3.7 V) | 1 | BRL 112.00 (3000 mAh) |
| LTE and GNSS antennas compatible with the board (usually shipped with it) | 1 each | – |
| Carrier SIM card with a **data plan**, **no PIN** | 1 | per plan |
| USB data cable compatible with the board | 1 | – |
| PLA filament for the 3D-printed enclosure (optional at this stage) | ~100 g | ~BRL 105.00/kg |

\* Prices from the project invoices (October 2026), without shipping. Approximate cost per unit, without the data plan: **about BRL 610**.

### 2.2 Workbench (once per lab)

- computer with Windows, Linux or macOS and internet access;
- multimeter;
- soldering station, helping hands with magnifier and accessories (maintenance and enclosures);
- 18650 battery charger;
- Android phone (or iPhone, with a macOS computer to build) with WhatsApp installed.

---

## 3. Preparing the computer

### 3.1 For the device (Arduino IDE)

1. Install the **Arduino IDE** (1.8.19 or 2.x).
2. In **File → Preferences → Additional boards manager URLs**, add:
   `https://espressif.github.io/arduino-esp32/package_esp32_index.json`
3. In **Tools → Board → Boards Manager**, install **esp32 (Espressif Systems)**.
4. Install the libraries used by the firmware:
   - **TinyGSM with A7670 support** and **StreamDebugger**: use the versions shipped with the official LilyGO examples (`LilyGO-T-A76XX` repository, `lib` folder), copying them into the Arduino `libraries` folder;
   - **PubSubClient** (by Nick O'Leary), from the Library Manager.
5. If the board does not show up as a serial port when plugged in, install the driver of its USB-serial converter (CH340 or CH9102).

### 3.2 For the app (Flutter)

1. Install **Flutter** (stable channel, 3.47 or newer), **Android Studio** (with the Android SDK) and **Java 17**. The project uses Gradle 9.3.1, Android Gradle Plugin 9.1.0 and Kotlin 2.4.0 (downloaded automatically on the first build).
2. Run `flutter doctor` in a terminal and fix what it reports.
3. Building for iPhone requires a macOS computer with Xcode.

---

## 4. Assembling and flashing the device

### 4.1 Assembly

1. **With the board powered off**, attach the LTE and GNSS antennas to the connectors marked on the board silkscreen.
2. Insert the **SIM card** in its slot, in the position shown on the board.
3. Fit the **18650 battery** in its holder, respecting the **polarity** (+ and −) marked on the board.

> Never power the 4G modem without the LTE antenna attached.

### 4.2 Credentials

1. Download the code: `git clone https://github.com/danilomonteirosouza/rastreador.git`
2. In `dispositivo/rastreador`, copy `secrets.example.h` to **`secrets.h`**.
3. Edit `secrets.h` and fill in:
   - `WIFI_SSID` and `WIFI_PASSWORD` – fallback Wi-Fi network;
   - `MQTT_SERVER`, `MQTT_USER` and `MQTT_PASSWORD` – HiveMQ Cloud data (section 5).

`secrets.h` is never sent to GitHub. Never publish passwords in the repository.

### 4.3 Board selection

Open `dispositivo/rastreador/utilities.h` and leave **only one** board uncommented (without `//`):

| Board | Line that must be active |
|---|---|
| T-Call A7670E (version V1.0 – check the silkscreen) | `#define LILYGO_T_CALL_A7670_V1_0` |
| T-Call A7670 (version V1.1) | `#define LILYGO_T_CALL_A7670_V1_1` |
| T-A7670E / T-A7670SA / T-A7670G (R2) | `#define LILYGO_T_A7670` |

> On the **T-A7670**, GPIO 33 is used by the modem. Before flashing that board, change `kLedPin` (GPIO 33) in `src/core/config/app_config.h`. See the README, section 5.1.

### 4.4 Flashing

1. Open `dispositivo/rastreador/rastreador.ino` in the Arduino IDE.
2. In **Tools**, choose the **ESP32 Dev Module** board and the board's **port**. The `src/` folder (the rest of the firmware) is compiled automatically.
3. Click **Upload** (right arrow) and wait for "Done uploading".
4. Open the **Serial Monitor** at **115200** and follow the boot. Expected:
   - `Modem answered at 115200` and `SIM card ready`;
   - `4G connection up on <CARRIER>` (or `Wi-Fi connected`);
   - `MQTT(S) connected to HiveMQ Cloud` (or `Wi-Fi MQTT connected`);
   - a few minutes later, outdoors: `GPS has valid coordinates` and `Message published`.

---

## 5. Preparing the server (HiveMQ Cloud)

1. Create a **HiveMQ Cloud** account and a *cluster*.
2. Write down the **cluster address** (ends in `.hivemq.cloud`). The port is **8883**.
3. In **Access Management**, create a user and password allowed to **publish and subscribe**.
4. Use these values in `secrets.h` (device) and in `secrets.dart` or the settings screen (app).
5. To test, use HiveMQ's own **Web Client**: subscribe to `rastreador` and watch the positions arrive.

> The **Serverless** plan used by the prototype will be retired by HiveMQ on December 31, 2026. For long-term use, choose another plan or MQTT broker and update the credentials.

---

## 6. Installing the app

1. In `aplicativo/lib`, copy `secrets.example.dart` to **`secrets.dart`** and fill in the HiveMQ address, user and password.
2. In a terminal, inside `aplicativo`:
   ```bash
   flutter pub get
   flutter build apk --release
   ```
3. The installer is at `aplicativo/build/app/outputs/flutter-apk/app-release.apk`.
4. Copy the APK to the Android phone and install it. You will need to allow "install unknown apps". The app shows up as **BoviTrace**.
5. To test with the phone connected over USB, use `flutter run`.
6. (Optional) Run the automated tests with `flutter test` (see the README, section 6.14).

---

## 7. Everyday use

### 7.1 Sign in and connect

1. Power the device in an **open area** (GPS needs to see the sky). The first position may take a few minutes.
2. Open **BoviTrace**. After the opening animation:
   - **first time:** tap **Criar conta** (create account), fill in name, e-mail and password (8+ characters with letters and digits) and confirm. An animation confirms the account;
   - **next times:** the account is remembered and the app opens straight on the map. If you signed out, enter your e-mail and password on **Entrar** (sign in).
3. Tap the **settings** button (top right) and, under **Conexão** (connection), check the **broker address**, **user**, **password** and **topic** (`rastreador`).
4. Under **Cerca virtual** (virtual fence), set the **radius** with the slider (50 m to 5 km). Under **Alertas** (alerts), choose **how to be warned** and fill in the fields that appear (section 7.5), then tap **ENVIAR TESTE** (send test). Under **Mapa** (map), choose the service (default: OpenStreetMap). These values are saved immediately.
5. Tap **CONECTAR** (connect). The button shows a spinner and stays blocked until it finishes; the state turns **ONLINE** (pulsing green dot). While connected, only **DESCONECTAR** (disconnect) is available: to change the broker data, disconnect first.

> You can also connect from the **Conectar** button on the "Sem conexão" (not connected) card on the home screen.

### 7.2 Set the area (virtual fence)

- The **first position received** becomes the center of the area automatically (violet marker and circle on the map).
- To move the center: take the device to the desired spot, wait for the position to update and tap the **flag** button (on the map) or **Usar posição atual como centro** (Settings → Cerca virtual).
- To change the size: adjust the **radius** in Settings → Cerca virtual (applies immediately, no reconnection).

### 7.3 Follow the animal

| On screen | Meaning |
|---|---|
| **ONLINE / CONECTANDO / OFFLINE** (top bar) | app connection to the server |
| Dot with waves on the map | current position of the device; turns **red** when it leaves the area |
| Circle and violet marker | limit and center of the area; the circle edge turns red when the animal is outside |
| **Crosshair** button | centers the map on the device |
| **Flag** button | uses the current position as the area center |
| Bottom sheet (drag up) | "Atualizado há…" (updated … ago), latitude and longitude, fence status (inside/outside, distance and radius) and the latest raw message |
| (i) icon in the map corner | map service credits (e.g. © OpenStreetMap contributors) |

### 7.4 Alerts

- **Leaving the area:** an animated warning ("Saiu da área!") appears at the top with a vibration, and the message "ALERTA: ... saiu da área de atuação", with the position and distance, goes out through the chosen service.
- **No data for 60 s:** the warning "Sem sinal do rastreador" appears and "ALERTA: ... está desconectado", with the last known position, goes out.
- When the animal comes back, the app shows "De volta à área" (back inside).
- Each alert is sent **once**. The area alert re-arms when the animal comes back; the disconnection alert, when a new position arrives.
- If an alert cannot be sent (no phone, no permission, no credit…), a message at the bottom of the screen explains why.

> **Important:** alerts are only produced while the **app is open** and connected. Keep the app on screen during monitoring.

### 7.5 Choosing how to be warned

In **Configurações → Alertas**, tap a service. The fields it needs appear below; tap **ENVIAR TESTE** to check it.

| Service | What happens on an alert | Cost | What to fill in |
|---|---|---|---|
| **WhatsApp (abrir conversa)** – default | WhatsApp opens with the message ready; **you tap Send** | free | phone with country and area codes |
| **CallMeBot (WhatsApp automático)** | the message arrives on WhatsApp **by itself** | free (unofficial service, for personal use) | phone + key (apikey) |
| **WhatsApp Cloud API (Meta)** | the message arrives on WhatsApp by itself, sent by an official business number | paid per message (about BRL 0.035 in Brazil, December 2026) | phone; the technician sets up the Meta account in `secrets.dart` |
| **Telegram (bot)** | the message arrives on Telegram by itself | free | chat id (tap **Detectar**) |
| **SMS (chip do celular)** | the phone sends an SMS **by itself** through its own SIM | per your phone plan (many plans include unlimited SMS) | phone with country and area codes |
| **SMS pelo rastreador (chip da placa)** | **the tracker** sends the SMS through its own SIM: when it leaves the area (even with the app closed) and when its 4G connects | per the board SIM plan | phone with country and area codes |

Greyed-out services still need credentials in `secrets.dart` (ask whoever builds the app).

**CallMeBot – first-time activation (each recipient):**
1. Follow the WhatsApp instructions at **callmebot.com**: save the CallMeBot number in your contacts and send it the activation message shown there.
2. You receive a message with your **apikey**. Paste it in **Chave (apikey)** and enter your phone.
3. Tap **ENVIAR TESTE**.

**Telegram – first-time setup:**
1. Whoever builds the app creates a bot with **@BotFather** on Telegram and puts its token in `secrets.dart` (`kTelegramBotToken`).
2. Each recipient opens the bot on Telegram and sends **/start**.
3. In the app, tap **Detectar**: the chat id is filled in automatically. Then tap **ENVIAR TESTE**.

**SMS – first time:** when you tap **ENVIAR TESTE** (or on the first alert), Android asks for permission to send SMS: tap **Allow**. If you deny it, the SMS app opens with the message ready for you to send; you can allow it later in Android Settings → Apps → BoviTrace → Permissions.

**SMS pelo rastreador – how it works:** the app hands the phone number and the area to the tracker through the server (nothing is recorded on the board). Keep the app connected at least once after choosing this service, and again whenever you change the number or move the area. Then the tracker itself checks every GPS position and sends the SMS; the app shows "A placa enviou o SMS de alerta…" when it is connected. **ENVIAR TESTE** asks the tracker to send a test SMS now (the tracker needs cellular signal).

**WhatsApp Cloud API (Meta):** requires a Meta Business account, a phone number dedicated to sending and an approved message template with one variable. This is a technician's task; see the README, section 6.9.

### 7.6 Turning off

1. In the app, Settings → **DESCONECTAR**. To switch users, use **Sair da conta** (sign out) in the **Conta** (account) section.
2. Turn the device off (or remove the battery) and store it in a dry place.

### 7.7 Notes

- Settings (address, user, topic, radius, alert service and its fields, and map) are **saved on the phone**. The **broker password is not saved**: it comes from the `secrets.dart` used to build the app.
- The **app account** (sign-in) exists only on this phone and has no password recovery. Keep your password.

---

## 8. Taking care of the equipment

### 8.1 18650 battery

- Use only the **proper charger** and never leave it charging unattended.
- Do not use dented, swollen, wet or hot batteries; dispose of them at a proper collection point.
- Respect the polarity when inserting it.

### 8.2 Board and antennas

- Hold the board by its edges and avoid touching components while it is powered.
- Never power the modem without the LTE antenna.
- Protect it from water, dust and falls. The prototype is **not waterproof**.
- Before soldering or measuring, cut the power and remove the battery.

### 8.3 SIM card and data plan

- Use a SIM **without a PIN** and with an active data plan. The device sends little traffic but stays connected all the time.
- When changing carriers, check that it is in the firmware list (Vivo, TIM, Claro). The device recognizes the carrier from the SIM by itself and uses the right APN. For another carrier, add its code (MCC+MNC) and APN to `kApns` in `dispositivo/rastreador/src/core/config/app_config.h`.

### 8.4 Passwords

- Keep `secrets.h` and `secrets.dart` only on your computer.
- If a password leaks, change it immediately in HiveMQ Cloud or on the Wi-Fi router and update the files.

---

## 9. Replicating BoviTrace

To build new units or take the project to another school:

1. **Materials:** get the items in section 2.1 for each device.
2. **Code:** clone the repository (section 4.2). No code change is needed to replicate – only the credentials and the board selection.
3. **Server:** use the same HiveMQ cluster or create one per school (section 5).
4. **Several devices at once:**
   - each board already identifies itself on the server with a unique code (`ESP32-A7670E-<MAC>`);
   - however, **all of them publish to the same `rastreador` topic**, and the app follows **one topic at a time**. To follow animals separately, change the topic in the firmware (`kTopicPosition` and `kTopicCommands`, in `src/core/config/app_config.h`) – e.g. `rastreador/animal01` – and enter the same name in the **Tópico** field of the app.
5. **Flash** each board (section 4.4) and **test** it with the serial monitor and the app before use.
6. **Record** each unit (board number, SIM, topic) in a workbench spreadsheet.
7. **Enclosure:** the lab PLA filament can be used to print protective cases. Keep the antennas away from metal.
8. **Ear tag and use on the animal:** planned for the second stage, with specialized technical staff.

### Suggested activities for new classes

| Level | Activity |
|---|---|
| Beginner | flash the firmware, read the serial monitor and follow the connection steps |
| Intermediate | publish test positions with the HiveMQ Web Client and watch the app and the alerts |
| Advanced | one topic per animal; add a new map service (`MapProvider`) or alert service (`AlertService`); add battery reading |
| Project | alert server running 24 h, SMS from the device, tamper sensor, route history, 3D enclosure, a new app screen as an independent `PageModule` |

---

## 10. Common problems

| Problem | What to do |
|---|---|
| The board does not show up on the computer | try another USB cable (it must carry data) and install the CH340/CH9102 driver |
| Build error `secrets.h: No such file` | create `secrets.h` from `secrets.example.h` (section 4.2) |
| Serial monitor shows `AutoBaud failed` | check the board selected in `utilities.h` and the battery/power |
| `SIM not available at boot` | reseat the SIM; disable the PIN on a phone |
| Keeps trying to register on the network | no coverage; check the LTE antenna or use the fallback Wi-Fi. Publish `statusRede` on the `rastreador` topic (HiveMQ Web Client) and read the answer on `rastreador/status`: it shows the carrier detected, the APN, whether 4G connected and which network is in use |
| Connected but no position | the GPS cannot see the sky; move to an open area and wait |
| App shows **OFFLINE** | check the HiveMQ address, user and password and the phone internet |
| The **CONECTAR** button does not respond | the app is already connecting or connected; to change the broker, tap **DESCONECTAR** first |
| Positions do not reach the app | the app topic must match the device topic (`rastreador`) |
| WhatsApp does not open on an alert | enter the phone with country and area codes, digits only |
| "Sem permissão de SMS" | allow SMS in Android Settings → Apps → BoviTrace → Permissions |
| "O SMS não foi enviado" | check the phone's SIM, signal and credit |
| "Chave do CallMeBot inválida" | activate CallMeBot again (section 7.5) and paste the new key |
| Telegram: "Nenhuma mensagem encontrada" | open the bot on Telegram, send /start and tap **Detectar** again |
| A service is greyed out | its credentials are missing in `secrets.dart` |
| The chosen map does not show | the service needs a key; without it the app uses OpenStreetMap |
| "Disconnected" alert for no apparent reason | the GPS took long to get a fix in that cycle; check whether the position comes back in the next cycle |
| Forgot the account password | clear the app data in the Android settings and create a new account |

More details in the [technical README](README.md), section 9.

---

## 11. FAQ

**Does it work without internet on the phone?**
No. The app receives positions through the cloud server.

**Does it work where there is no cellular signal?**
Only if the configured Wi-Fi is in range. Without 4G and Wi-Fi the device cannot transmit and the app raises the disconnection alert.

**How often is the position updated?**
About once a minute; it may take longer when the GPS needs time to get a fix.

**Does my app account work on another phone?**
No. Accounts are stored only on the phone where they were created.

**Do the alerts cost anything?**
WhatsApp (open chat), CallMeBot and Telegram are free. SMS costs what your phone plan charges (often included). The official WhatsApp Cloud API (Meta) is paid per message.

**Do I receive alerts with the app closed?**
Yes, with **SMS pelo rastreador**: the tracker checks the area and sends the SMS by itself. The other services (WhatsApp, Telegram, phone SMS) need the app open.

**Can I use another map, including a paid one?**
Yes. The app accepts other map services; a technician only needs to add the service (with its key) as described in the README, section 6.10.

**Can the prototype go on the animal now?**
No. The ear tag and its fitting are part of the second stage, with specialized technical staff.
