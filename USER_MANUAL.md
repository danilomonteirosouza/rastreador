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

On a phone, BoviTrace shows **where every animal of the herd is** and **warns** – on screen, by SMS sent by the tracker itself and through the service you choose (WhatsApp, Telegram or SMS) – when:

- an animal **leaves its area** (a named pasture with a radius in meters);
- a tracker **stops transmitting** for more than 3 minutes (turned off, no signal, damaged or tampered with).

How it works:

```
[Trackers with GPS and 4G] --internet--> [MQTT server in the cloud] --internet--> [Phone app]
        └── SMS by the tracker's own SIM --> [team phone + supervision phones]
```

- **One or many trackers, the same firmware.** Each board identifies itself by its chip; a new one shows up in the app as **"Nova placa encontrada"** and is added in a few taps. Nothing is programmed per animal.
- **Everything from the app, over the air:** server, Wi-Fi, carrier APN, SMS phones, area and the outputs (siren, relay, LED) are sent to the boards through the server. Once on the animal, the tracker does not need to be touched again.
- **Teams and profiles:** each employee (team) gets the SMS of their own animals on their own phone; supervision phones get everything. Profiles: **Administrador**, **Gestor** and **Funcionário**.

Each tracker sends its position about **once a minute**, over the **4G** network of Vivo, TIM or Claro or, when 4G is not available, over a **Wi-Fi** network set in the app.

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

> On the **T-A7670**, GPIO 33 is used by the modem. After adding that board in the app, move its factory **LED** output to a free port (Comandos → ⋮ → Editar). See the README, section 5.1.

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
4. Use these values in `secrets.h` (device) and `secrets.dart` (app). They are only the **starting values**: later, the server can be changed from the app for every tracker at once (section 7.10).
5. To test, use HiveMQ's own **Web Client**: subscribe to `rastreador/#` and watch the trackers' messages arrive.

> Other servers work too: **EMQX Cloud**, your own **Mosquitto** or another MQTT broker with user and password. AWS IoT and Azure are not compatible (they require a certificate per device).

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
6. (Optional) Run the automated tests with `flutter test` (see the README, section 6.15).

---

## 7. Everyday use

### 7.1 Sign in, connect and your profile

1. Power the trackers in an **open area** (GPS needs to see the sky). The first position may take a few minutes.
2. Open **BoviTrace**. After the opening animation:
   - **first time:** tap **Criar conta** (create account), fill in name, e-mail and password (8+ characters with letters and digits) and confirm;
   - **next times:** the account is remembered and the app opens straight on the map.
3. On the "Sem conexão" (not connected) card at the bottom of the map, tap **Conectar**. The top pill turns **ONLINE**.
4. Your **profile** appears in the side menu (☰), under your name:
   - the **first person** to connect becomes the **Administrador**;
   - everyone else must be added by the Administrador (section 7.8); until then the menu shows "Aguardando liberação do administrador" and no animals.

| Profile | What it can do |
|---|---|
| **Funcionário** | sees and operates only the animals of their team (map, list, outputs, network status) |
| **Gestor** | everything with the herd: animals, areas, teams, outputs, alerts and supervision phones |
| **Administrador** | everything, plus servers, the trackers' network, where the data lives and the users |

### 7.2 Adding trackers to the herd

1. Turn the new tracker on. In a few seconds the map shows **"Nova placa encontrada"** (new board found).
2. Tap **Adicionar**, give the animal a **name** and a **color** and choose its **area**:
   - an existing area; or
   - **Nova área aqui (posição atual)**: creates an area centered on the tracker's position, with a name and a radius.
3. The animal shows up on the map and in **Rebanho** (herd).

> Adding a tracker on one phone makes it appear on every phone (the data is shared through the server).

### 7.3 Following the herd

| On screen | Meaning |
|---|---|
| **☰** (top left) | side menu: **Mapa**, **Rebanho**, **Comandos**, **Equipes**, **Áreas**, **Ajustes** |
| **ONLINE / CONECTANDO / OFFLINE** | app connection to the server |
| Colored dot with the animal's name | position of each animal; **red** when outside its area, **grey** without signal |
| Circles | the areas (pastures); the edge turns red when an animal is outside |
| Bottom panel | how many are **na área**, **fora** (outside) and **sem sinal** (no signal); **fit the herd** button (frames every animal) and **list** button |
| **Rebanho** | list with search, filters (*Fora da área*, *Sem sinal*, *Sem equipe*) and the status of each animal |
| Tap an animal | its sheet: status, area, team, network, outputs, **Status da rede** (carrier, signal, Wi-Fi, which phones get its SMS), **SMS de teste**, **Editar**, **Remover** |

To change several animals at once (area or team): in **Rebanho**, **touch and hold** one animal, tap the others, then **Equipe** or **Área** at the bottom.

### 7.4 Areas (pastures)

- **Áreas → Nova área:** name, radius (50 m to 5 km) and the center, taken from the position of an animal.
- Each animal belongs to one area. Its tracker receives the area over the air and checks it by itself.
- To edit or remove an area, use the **⋮** menu of the area.

### 7.5 Teams and phones

- **Equipes → Nova equipe:** team name, responsible employee and **phone with country and area codes** (e.g. `5581999999999`).
- **Adicionar animais** (on the team card):
  - **Todos de uma área**: every animal of a pasture;
  - **Os próximos animais sem equipe**: type how many (e.g. 500);
  - or select animals in **Rebanho** (touch and hold).
- The team phone receives the SMS of **its** animals. Animals without a team use the general phone (Ajustes → Alertas).
- **Supervision phones** (Ajustes → Alertas → **Celulares da supervisão**, up to 3): receive the SMS of **every** tracker, of every team and area.
- Each tracker sends each SMS to at most **4 numbers** (team + supervision); each one costs an SMS on the tracker's SIM.

### 7.6 Alerts

- **Leaving the area:** the animal turns red, an animated warning shows its name and area, and – with **SMS pelo rastreador** – the **tracker itself** sends `BoviTrace ALERTA: Mimosa saiu de Pasto 1 ...` with a map link to its phones, even with the app closed. The app then shows "Mimosa: a placa enviou o SMS de alerta … para ***4051, ***3033".
- **No signal for 3 minutes:** the warning "Sem sinal" appears in the app.
- The tracker also sends an SMS when its 4G connects and whenever its settings change (so the phones always know the settings in effect).
- Each alert is sent **once** per event; it re-arms when the animal comes back.

### 7.7 Choosing how to be warned

In **Ajustes → Alertas**, tap a service. The fields it needs appear below; tap **ENVIAR TESTE** to check it.

| Service | What happens on an alert | Cost | What to fill in |
|---|---|---|---|
| **SMS pelo rastreador (chip da placa)** – recommended | **each tracker** sends the SMS through its own SIM to its team's phone and the supervision phones, even with the app closed | per the board SIM plan | general phone (animals without a team) |
| **WhatsApp (abrir conversa)** | WhatsApp opens with the message ready; **you tap Send** | free | phone with country and area codes |
| **CallMeBot (WhatsApp automático)** | the message arrives on WhatsApp **by itself** | free (unofficial service, for personal use) | phone + key (apikey) |
| **WhatsApp Cloud API (Meta)** | sent by an official business number | paid per message | phone; the technician sets up the Meta account in `secrets.dart` |
| **Telegram (bot)** | the message arrives on Telegram by itself | free | chat id (tap **Detectar**) |
| **SMS (chip do celular)** | the phone sends an SMS by itself through its own SIM | per your phone plan | phone with country and area codes |

Greyed-out services still need credentials in `secrets.dart` (ask whoever builds the app). The services other than **SMS pelo rastreador** work only while the app is open.

**CallMeBot – first-time activation (each recipient):** follow the WhatsApp instructions at **callmebot.com**, paste the **apikey** you receive in **Chave (apikey)**, enter your phone and tap **ENVIAR TESTE**.

**Telegram – first-time setup:** whoever builds the app creates a bot with **@BotFather** and puts its token in `secrets.dart`; each recipient sends **/start** to the bot; in the app, tap **Detectar** and then **ENVIAR TESTE**.

**SMS (chip do celular) – first time:** Android asks for permission to send SMS: tap **Allow**.

### 7.8 Users and profiles (Administrador)

1. **Ajustes → Conta → Usuários e perfis → +** (Novo usuário).
2. Enter the **e-mail** the person will use to sign in, the name, the **profile** and, for an employee, the **team**.
3. The person creates their own account on their phone with **that same e-mail** (the password stays only on their phone) and connects: the profile arrives by itself.

- The only Administrador cannot be removed or demoted – create a second one first. **Keep at least two administrators.**
- To change someone's profile or team, use the **⋮** menu of the user.

### 7.9 Outputs and commands (siren, relay, LED)

Connect what you need to the tracker **once**, on a free port, then control it from the app:

1. **Comandos:** choose the tracker. The card **Portas da placa** shows the ports the tracker itself reports: **livre** (free), in use and reserved.
2. **+** (Nova saída): name (e.g. *Sirene*), free port, **Liga com nível baixo** (common in relay modules) and, optionally, **Desligar sozinha após (s)** (turns off by itself after some seconds).
3. **Ligar / Desligar:** choose **Neste animal** (this tracker) or **Em todo o rebanho** (every tracker that has an output with the same name).

The tracker confirms each command; the dot next to the output turns green when it is on.

### 7.10 Server, Wi-Fi and data (Administrador)

- **Ajustes → Placas:** Wi-Fi network and carrier APN, sent over the air to every tracker. Each one confirms; if a tracker cannot connect with the new settings, it goes back to the previous ones by itself in 2 minutes.
- **Ajustes → Servidor → Trocar de servidor:** moves the app **and every tracker** to another MQTT server:
  1. choose the provider (**HiveMQ Cloud**, **EMQX Cloud**, **Mosquitto / servidor próprio** or **Outro broker MQTT**) and copy address, user and password from its console (the screen says where to find them);
  2. tap **TESTAR E TROCAR**. The app tests the new server, copies the data to it, sends it to the trackers and waits for each connected tracker to confirm there. Only then the app switches;
  3. if any connected tracker cannot reach the new server, **everything goes back** to the current server and nothing is lost. Trackers that are off move when they come back.
- **Ajustes → Servidor → Onde ficam os dados do rebanho:** by default the data (animals, areas, teams, users) lives on the MQTT server itself. It can move to the cloud (**Firebase**, **Supabase** or your own API): fill in the address and key, tap **Testar** and then **Copiar o cadastro e usar**.

### 7.11 Turning off

1. In the app, Ajustes → Servidor → **DESCONECTAR**. To switch users, use **Sair da conta** (sign out) in **Conta**.
2. Turn the trackers off (or remove the battery) and store them in a dry place.

### 7.12 Notes

- Settings are **saved on the phone**; the server password and the cloud key are stored **encrypted**.
- The **app account** (sign-in) exists only on this phone and has no password recovery; the profile comes from the shared user list.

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
- If a password leaks, change it on the server and use **Trocar de servidor** (or **Ajustes → Placas** for the Wi-Fi) so every tracker gets the new one over the air.

---

## 9. Replicating BoviTrace

To build new units or take the project to another school:

1. **Materials:** get the items in section 2.1 for each device.
2. **Code:** clone the repository (section 4.2). No code change is needed to replicate – only the starting credentials and the board selection.
3. **Server:** use the same HiveMQ cluster or create one per school (section 5).
4. **Several devices at once:** flash **the same firmware** on every board. Each one identifies itself by its chip (a 12-character code, the last 4 shown in the app as "Placa f3c4") and uses its own topics, `rastreador/<code>/…`. They show up in the app as new boards; just add them (section 7.2).
5. **Flash** each board (section 4.4) and **test** it with the serial monitor and the app before use.
6. **Record** each unit (board code, SIM, animal) in a workbench spreadsheet.
7. **Without boards:** the herd simulator (`ferramentas/sim_rebanho.py`, README section 6.15) creates virtual trackers for classes and tests.
8. **Enclosure:** the lab PLA filament can be used to print protective cases. Keep the antennas away from metal.
9. **Ear tag and use on the animal:** planned for the second stage, with specialized technical staff.

### Suggested activities for new classes

| Level | Activity |
|---|---|
| Beginner | flash the firmware, read the serial monitor and follow the connection steps |
| Intermediate | run the herd simulator; publish test positions with the HiveMQ Web Client and watch the app and the alerts |
| Advanced | outputs (relay, siren) configured from the app; a new map service (`MapProvider`) or alert service (`AlertService`); battery reading |
| Project | alert server running 24 h, SMS from the device, tamper sensor, route history, 3D enclosure, a new app screen as an independent `PageModule` |

---

## 10. Common problems

| Problem | What to do |
|---|---|
| The board does not show up on the computer | try another USB cable (it must carry data) and install the CH340/CH9102 driver |
| Build error `secrets.h: No such file` | create `secrets.h` from `secrets.example.h` (section 4.2) |
| Serial monitor shows `AutoBaud failed` | check the board selected in `utilities.h` and the battery/power |
| `SIM not available at boot` | reseat the SIM; disable the PIN on a phone |
| Keeps trying to register on the network | no coverage; check the LTE antenna or set a Wi-Fi in Ajustes → Placas. On the animal's sheet, tap **Status da rede**: it shows the carrier, the APN, the signal and which network is in use |
| Connected but no position | the GPS cannot see the sky; move to an open area and wait |
| App shows **OFFLINE** | tap **Conectar**; check the phone internet and the server in Ajustes → Servidor |
| The **Conectar** button does not respond | the app is already connecting or connected |
| A tracker does not show up | it is off or without signal; or your profile is Funcionário and the tracker is not in your team |
| "Aguardando liberação do administrador" | ask the Administrador to add your e-mail in Usuários e perfis |
| The SMS does not arrive on a phone | check the team phone and the supervision phones (with country and area codes); on the animal's sheet, **Status da rede** shows to which numbers the tracker sends |
| "Trocar de servidor" says "O servidor não respondeu" | wrong address or port; nothing was changed – check the provider's console |
| The server switch was undone | a connected tracker could not reach the new server (signal, password or certificate); try again |
| WhatsApp does not open on an alert | enter the phone with country and area codes, digits only |
| "Sem permissão de SMS" | allow SMS in Android Settings → Apps → BoviTrace → Permissions |
| "O SMS não foi enviado" | check the phone's SIM, signal and credit |
| "Chave do CallMeBot inválida" | activate CallMeBot again (section 7.7) and paste the new key |
| Telegram: "Nenhuma mensagem encontrada" | open the bot on Telegram, send /start and tap **Detectar** again |
| A service is greyed out | its credentials are missing in `secrets.dart` |
| The chosen map does not show | the service needs a key; without it the app uses OpenStreetMap |
| "Sem sinal" alert for no apparent reason | the tracker lost its network for more than 3 minutes; check whether it comes back |
| Forgot the account password | clear the app data in the Android settings and create a new account |

More details in the [technical README](README.md), section 9.

---

## 11. FAQ

**Does it work without internet on the phone?**
No. The app receives positions through the cloud server.

**Does it work where there is no cellular signal?**
Only if the Wi-Fi set in Ajustes → Placas is in range. Without 4G and Wi-Fi the tracker cannot transmit and the app shows "Sem sinal".

**How many trackers can I follow?**
As many as the server plan allows – the same firmware on every board. Employees receive only the trackers of their team.

**Do I need to take the tracker off the animal to change something?**
No. Server, Wi-Fi, APN, SMS phones, area and outputs are all sent over the air from the app.

**How often is the position updated?**
About once a minute; it may take longer when the GPS needs time to get a fix.

**Does my app account work on another phone?**
The sign-in account is stored only on the phone where it was created; create one with the same e-mail on the other phone and your profile (given by the Administrador) comes with it.

**Do the alerts cost anything?**
WhatsApp (open chat), CallMeBot and Telegram are free. SMS costs what your phone plan charges (often included). The official WhatsApp Cloud API (Meta) is paid per message.

**Do I receive alerts with the app closed?**
Yes, with **SMS pelo rastreador**: each tracker checks its area and sends the SMS by itself to its team's phone and the supervision phones. The other services (WhatsApp, Telegram, phone SMS) need the app open.

**Can I use another map, including a paid one?**
Yes. The app accepts other map services; a technician only needs to add the service (with its key) as described in the README, section 6.11.

**Can the prototype go on the animal now?**
No. The ear tag and its fitting are part of the second stage, with specialized technical staff.
