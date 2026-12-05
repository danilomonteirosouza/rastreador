# BoviTrace – Rastreador de bovinos (dispositivo + aplicativo)

Documentação técnica do **BoviTrace**, sistema de monitoramento e rastreamento de bovinos para prevenção de furto (abigeato), desenvolvido no **AgroLab CRIA** da Escola Técnica Estadual Aderico Alves de Vasconcelos (ETEAAV, Goiana-PE), no âmbito do projeto FACEPE **ARC-0632-1.03/26** (Edital FACEPE nº 19/2026 – Espaços CRIA).

> **Escopo desta etapa:** dispositivo de hardware, software embarcado (firmware), infraestrutura de comunicação MQTT e aplicativo móvel, integrados e validados em laboratório.
> Em uma **segunda etapa**, o dispositivo será adaptado ao formato de **brinco** e implantado no animal com o auxílio de pessoal técnico especializado.

📘 **Manual do Usuário** (montagem, uso, cuidados e replicação): [MANUAL_DO_USUARIO.md](MANUAL_DO_USUARIO.md)

---

## Sumário

1. [Visão geral](#1-visão-geral)
2. [Arquitetura](#2-arquitetura)
3. [Estrutura do repositório](#3-estrutura-do-repositório)
4. [Protocolo de comunicação (MQTT)](#4-protocolo-de-comunicação-mqtt)
5. [Dispositivo (firmware ESP32 + A7670)](#5-dispositivo-firmware-esp32--a7670)
6. [Aplicativo móvel (Flutter)](#6-aplicativo-móvel-flutter)
7. [Configuração de credenciais](#7-configuração-de-credenciais)
8. [Manual de operação](#8-manual-de-operação)
9. [Diagnóstico e solução de problemas](#9-diagnóstico-e-solução-de-problemas)
10. [Limitações conhecidas](#10-limitações-conhecidas)
11. [Próximos passos](#11-próximos-passos)
12. [Manutenção desta documentação](#12-manutenção-desta-documentação)

---

## 1. Visão geral

O BoviTrace é composto por três camadas:

| Camada | Componente | Função |
|---|---|---|
| **Dispositivo** | ESP32 + modem SIMCom A7670E (LTE Cat-1) com GNSS integrado – placa LilyGO TTGO T-Call A7670E | Obtém a posição por satélite e a publica na internet pela rede 4G ou, na falta dela, por Wi-Fi |
| **Comunicação** | Broker MQTT **HiveMQ Cloud** (TLS, porta 8883, usuário e senha) | Recebe as posições do dispositivo e as entrega ao aplicativo; transporta comandos e confirmações |
| **Aplicação** | Aplicativo **Flutter** (Android e iOS) | Login local, mapa com o animal, cerca virtual e alertas (banner animado no app e WhatsApp) |

Fluxo resumido: o dispositivo lê o GNSS a cada ciclo de ~1 minuto → publica `latitude: X, longitude: Y` no tópico `rastreador` → o aplicativo, inscrito no mesmo tópico, atualiza o mapa, calcula a distância até o centro da cerca e, se o animal sair da área ou o dispositivo parar de transmitir por 60 s, abre o WhatsApp com a mensagem de alerta.

---

## 2. Arquitetura

### 2.1 Visão de componentes

```mermaid
flowchart LR
    subgraph DISP["Dispositivo – LilyGO T-Call A7670E"]
        GNSS["GNSS integrado<br/>(AT+CGNSSINFO)"]
        MODEM["Modem SIMCom A7670E<br/>LTE Cat-1 + GSM"]
        ESP["ESP32<br/>firmware v2 (camadas em src/)"]
        WIFI["Wi-Fi do ESP32<br/>(contingência)"]
        GNSS --- MODEM
        ESP <-- "UART (SerialAT)<br/>comandos AT" --> MODEM
        ESP --- WIFI
    end

    subgraph NUVEM["Nuvem"]
        BROKER["HiveMQ Cloud<br/>MQTT sobre TLS :8883<br/>autenticação usuário/senha"]
    end

    subgraph CEL["Celular do produtor"]
        APP["Aplicativo Flutter v3<br/>(shell + microfrontends + design system)"]
        MAPA["Serviço de mapa (MapProvider)<br/>padrão: OpenStreetMap"]
        WA["WhatsApp<br/>(link wa.me)"]
        APP --> MAPA
        APP --> WA
    end

    MODEM -- "4G: cliente MQTT(S) nativo do modem<br/>(AT+CMQTT*, QoS 1)" --> BROKER
    WIFI -- "Wi-Fi: PubSubClient + WiFiClientSecure<br/>(QoS 0)" --> BROKER
    BROKER -- "assinatura do tópico rastreador<br/>(QoS 0)" --> APP
```

### 2.2 Sequência de uma posição até o alerta

```mermaid
sequenceDiagram
    autonumber
    participant G as GNSS (A7670E)
    participant F as Firmware (ESP32)
    participant B as HiveMQ Cloud
    participant A as Aplicativo
    participant W as WhatsApp

    F->>G: AT+CGNSSPWR=0 / AT+CGNSSMODE=1 / AT+CGNSSPWR=1
    Note over F: aguarda 30 s (janela do primeiro fix)
    loop a cada 5 s, até 60 tentativas
        F->>G: AT+CGNSSINFO
        G-->>F: +CGNSSINFO: ... lat, N/S, lon, E/W ...
    end
    F->>B: PUBLISH rastreador<br/>"latitude: -7.5612345, longitude: -35.0012345"
    B->>A: entrega da mensagem
    A->>A: atualiza mapa, mede distância ao centro da cerca
    alt distância > raio configurado
        A->>W: abre wa.me/<telefone>?text=ALERTA: ... saiu da área de atuação
    end
    Note over A: se nenhuma posição chegar em 60 s:<br/>alerta "tópico desconectado" no WhatsApp
```

### 2.3 Conectividade do dispositivo (decisão de rede)

```mermaid
flowchart TD
    B["Boot"] --> M{"Modem respondeu<br/>(AutoBaud)?"}
    M -- não --> X1["setup encerrado<br/>(dispositivo fica inativo)"]
    M -- sim --> S{"SIM pronto em até 10 s?<br/>(AT+CPIN?)"}
    S -- não --> W1["Conecta Wi-Fi<br/>(até 30 s)"]
    S -- sim --> C["Sequência de operadoras:<br/>VIVO → TIM → CLARO"]
    C -- conectou --> G["Internet via 4G"]
    C -- falhou --> W1
    W1 -- conectou --> WI["Internet via Wi-Fi"]
    W1 -- falhou --> X2["setup encerrado"]
    G --> MQ["MQTT(S) nativo do modem"]
    WI --> MQW["MQTT via PubSubClient"]
    MQ --> R["systemReady = true<br/>loop principal"]
    MQW --> R
```

---

## 3. Estrutura do repositório

```
rastreador/
├── README.md / MANUAL_DO_USUARIO.md  ← documentação técnica e manual
├── .gitignore                        ← ignora os arquivos de credenciais locais
├── dispositivo/
│   └── rastreador/                   ← sketch Arduino (a pasta tem o mesmo nome do .ino)
│       ├── rastreador.ino            ← raiz de composição (cria os objetos; setup/loop)
│       ├── src/                      ← firmware em camadas (seção 5.3)
│       │   ├── platform/  config/  core/  ports/  hal/  adapters/  app/
│       ├── utilities.h               ← mapa de pinos das placas LilyGO (seleção da placa)
│       ├── secrets.example.h         ← modelo de credenciais (copiar para secrets.h)
│       └── readme.md                 ← comandos AT básicos de diagnóstico
└── aplicativo/                       ← projeto Flutter (workspace Dart)
    ├── pubspec.yaml / pubspec.lock   ← shell do aplicativo, lista do workspace e splash nativa
    ├── assets/branding/              ← logotipo da splash nativa
    ├── lib/
    │   ├── main.dart                 ← ponto de entrada
    │   ├── app/                      ← shell: composição, splash, navegação, tela principal, conta
    │   └── secrets.example.dart      ← modelo de credenciais (copiar para secrets.dart)
    ├── packages/                     ← microfrontends e design system (seção 6.2)
    │   ├── core/  ui/  auth/  map_kit/  telemetry/  monitoring/  alerts/  settings/
    └── android/ ios/ web/ windows/ linux/ macos/   ← projetos de plataforma
```

Os arquivos `dispositivo/rastreador/secrets.h` e `aplicativo/lib/secrets.dart` **não são versionados** (ver seção 7).

---

## 4. Protocolo de comunicação (MQTT)

### 4.1 Broker

| Item | Valor |
|---|---|
| Serviço | HiveMQ Cloud (cluster próprio do projeto) |
| Porta | **8883** (MQTT sobre TLS) |
| Autenticação | usuário e senha do HiveMQ (definidos em `secrets.h` / `secrets.dart`) |
| Certificado raiz | ISRG Root X1 (Let's Encrypt), embutido no firmware em `root_ca` |

### 4.2 Tópicos

| Tópico | Quem publica | Quem assina | Conteúdo |
|---|---|---|---|
| `rastreador` | dispositivo | aplicativo **e** dispositivo | posição GNSS (texto) e, no sentido inverso, comandos para o dispositivo |
| `rastreador/ack` | dispositivo | — (disponível para monitoramento) | confirmação de comando (JSON) |
| `firstAttemptConnection` | dispositivo | — | mensagem `Communication working properly`, publicada a cada conexão MQTT bem-sucedida |

### 4.3 Formatos de mensagem

**Posição** (tópico `rastreador`), sempre com 7 casas decimais, graus decimais, sul e oeste negativos:

```
latitude: -7.5612345, longitude: -35.0012345
```

**Confirmação de comando** (tópico `rastreador/ack`):

```json
{"type":"ack","cmd":"ligarLed","status":"ok","detail":"executado","network":"4G","millis":123456}
```

| Campo | Valores |
|---|---|
| `status` | `ok` (comando reconhecido e aplicado) ou `ignored` (comando não cadastrado) |
| `detail` | `executado` ou `comando nao cadastrado` |
| `network` | `4G`, `WiFi` ou `NONE` – interface em uso no momento |
| `millis` | tempo desde o boot do ESP32, em ms |

**Formatos aceitos pelo aplicativo** (em ordem de tentativa):

1. `latitude: <num>, longitude: <num>` (sem diferenciar maiúsculas/minúsculas) – formato publicado pelo firmware;
2. JSON `{"lat": <num>, "lng": <num>}`;
3. `<lat>,<lng>` (dois números separados por vírgula).

### 4.4 Qualidade de serviço (QoS)

| Trecho | QoS |
|---|---|
| Dispositivo → broker, via 4G (cliente nativo do modem) | 1 (publicação e assinatura) |
| Dispositivo → broker, via Wi-Fi (PubSubClient) | 0 (publicação; PubSubClient publica em QoS 0) |
| Broker → aplicativo | 0 (assinatura `MqttQos.atMostOnce`) |

> **Observação:** como o dispositivo publica a posição e assina o mesmo tópico `rastreador`, ele também recebe a própria posição. Essa mensagem não corresponde a nenhum comando e gera uma confirmação `ignored` em `rastreador/ack`, sem efeito sobre o funcionamento.

---

## 5. Dispositivo (firmware ESP32 + A7670)

### 5.1 Hardware

| Item | Especificação |
|---|---|
| Placa usada no protótipo | **LilyGO TTGO T-Call A7670E** (versão **V1.0**, conforme serigrafia da placa) |
| Microcontrolador | ESP32 (Wi-Fi 2,4 GHz) |
| Modem | SIMCom A7670E – LTE Cat-1, com GSM |
| GNSS | integrado ao modem, acessado por comandos `AT+CGNSS*` |
| Chip | SIM de operadora com plano de dados (Vivo, TIM ou Claro já configuradas) |
| Alimentação | conforme a placa (USB/bateria); o firmware atual não mede bateria |

**Mapa de pinos – LilyGO T-Call A7670 V1.0** (seleção `LILYGO_T_CALL_A7670_V1_0` em `utilities.h`):

| Sinal | GPIO | Observação |
|---|---|---|
| `MODEM_TX_PIN` | 26 | TX do ESP32 → RX do modem |
| `MODEM_RX_PIN` | 25 | RX do ESP32 ← TX do modem |
| `BOARD_PWRKEY_PIN` | 4 | pulso de liga do modem |
| `MODEM_RESET_PIN` | 27 | reset do modem, **ativo em nível baixo** |
| `MODEM_DTR_PIN` | 14 | mantido em nível baixo |
| `MODEM_RING_PIN` | 13 | não utilizado pelo firmware |
| `BOARD_LED_PIN` | 12 | LED da placa (não utilizado pelo firmware) |
| `MOTORES` (saída do projeto) | 17 | acionada pelos comandos `ligarMotor` / `desligarMotor` |
| `LED` (saída do projeto) | 33 | acionada pelos comandos `ligarLed` / `desligarLed` (lógica invertida) |

**Uso com a placa LilyGO T-A7670SA R2** (também adquirida pelo projeto): comente `LILYGO_T_CALL_A7670_V1_0` e descomente `LILYGO_T_A7670` em `utilities.h`. Os pinos passam a ser:

| Sinal | GPIO |
|---|---|
| `MODEM_TX_PIN` / `MODEM_RX_PIN` | 26 / 27 |
| `BOARD_PWRKEY_PIN` | 4 |
| `BOARD_POWERON_PIN` | 12 (precisa ficar em nível alto para alimentar o modem; o firmware já trata) |
| `MODEM_RESET_PIN` | 5 (ativo em nível alto) |
| `MODEM_DTR_PIN` | 25 |
| `MODEM_RING_PIN` | 33 – **conflita com a saída `LED` (GPIO 33)**: altere ou remova essa saída antes de usar esta placa |
| `BOARD_BAT_ADC_PIN` | 35 (leitura de bateria disponível na placa) |

> Verifique também se a variante adquirida responde aos comandos `AT+CGNSS*` (GNSS integrado ao modem), usados pelo firmware.

### 5.2 Ambiente de desenvolvimento

| Item | Detalhe |
|---|---|
| IDE | Arduino IDE 1.8.19 ou 2.x (ou PlatformIO) com o pacote de placas **ESP32 (Espressif)** 3.x; os arquivos de `src/` são compilados automaticamente com o sketch |
| Placa na IDE | **ESP32 Dev Module** (validada; FQBN `esp32:esp32:esp32`) |
| Bibliotecas | **TinyGSM** com suporte a `TINY_GSM_MODEM_A7670` (versão distribuída no repositório de exemplos LilyGO-T-A76XX), **PubSubClient**, **StreamDebugger**; `WiFi` e `WiFiClientSecure` vêm com o pacote ESP32 |
| Driver USB-serial | conforme o conversor da placa (CH340/CH9102) |
| Monitor serial | **115200 baud** |

### 5.3 Organização do firmware (v2 – camadas)

O firmware segue os princípios **SOLID** e a **Clean Architecture**: a regra de negócio (rastrear, manter conexão, tratar comandos) depende apenas de **interfaces**; o hardware (modem, Wi-Fi, GPIO) fica em adaptadores que implementam essas interfaces. O `rastreador.ino` é só a **raiz de composição**: cria os objetos, injeta as dependências e executa `setup()`/`loop()`.

```mermaid
flowchart TB
    INO["rastreador.ino<br/>raiz de composição"]
    subgraph APP["src/app – casos de uso"]
        CM["ConnectivityManager<br/>boot, failover 4G ⇄ Wi-Fi, reconexão MQTT"]
        TS["TrackerService<br/>ciclo do GNSS e publicação"]
        CP["CommandProcessor<br/>comandos e ACK"]
    end
    subgraph PORTS["src/ports – interfaces"]
        INL["INetworkLink"]
        IMT["IMessageTransport"]
        IPP["IPositionProvider"]
        IAC["IActuator"]
    end
    subgraph ADP["src/adapters"]
        CL["CellularLink (4G)"]
        WL["WifiLink"]
        MMT["ModemMqttTransport<br/>AT+CMQTT*"]
        WMT["WifiMqttTransport<br/>PubSubClient"]
        GN["A7670Gnss<br/>AT+CGNSS*"]
    end
    subgraph HAL["src/hal"]
        AT["ModemAt<br/>canal AT + TinyGSM"]
        SIM["SimMonitor"]
        GPIO["GpioActuator"]
    end
    CORE["src/core – ILogger/SerialLogger, PriorityWindow, NetworkState, GeoPosition<br/>src/config – app_config.h, root_ca"]
    INO --> APP
    CM --> INL & IMT
    TS --> IPP
    CP --> IAC
    CL -.implementa.-> INL
    WL -.implementa.-> INL
    MMT -.implementa.-> IMT
    WMT -.implementa.-> IMT
    GN -.implementa.-> IPP
    GPIO -.implementa.-> IAC
    CL & MMT & GN --> AT
    CL --> SIM
```

| Camada / arquivo | Classe | Responsabilidade |
|---|---|---|
| `src/config/app_config.h` | `cfg::` | tópicos, tempos, operadoras (`kApns`), pinos de saída; lê as credenciais de `secrets.h` |
| `src/config/root_ca.*` | `kRootCa` | certificado ISRG Root X1 (TLS) |
| `src/core/logger.*` | `ILogger`, `SerialLogger` | log `[millis ms] [INFO/OK/WARN/ERRO]` no monitor serial |
| `src/core/priority_window.h` | `PriorityWindow` | janela de 5 s que pausa tarefas não críticas após um comando |
| `src/core/network_state.h` | `NetworkState` | interface em uso (4G/Wi-Fi) e `systemReady` |
| `src/ports/*` | `INetworkLink`, `IMessageTransport`, `IPositionProvider`, `IActuator` | contratos usados pelos casos de uso |
| `src/hal/modem_at.*` | `ModemAt` | reset/PWRKEY, AutoBaud, envio de comandos AT e espera de respostas; expõe o TinyGSM |
| `src/hal/sim_monitor.*` | `SimMonitor` | `AT+CPIN?` com filtro anti-ruído (debounce) de remoção/retorno |
| `src/hal/gpio_actuator.h` | `GpioActuator` | saídas GPIO 17 (motor) e 33 (LED) |
| `src/adapters/cellular_link.*` | `CellularLink` | preparo do rádio, registro, APNs Vivo/TIM/Claro, saúde do 4G |
| `src/adapters/wifi_link.*` | `WifiLink` | Wi-Fi de contingência e saúde do enlace |
| `src/adapters/modem_mqtt_transport.*` | `ModemMqttTransport` | MQTT(S) nativo do A7670 (certificado, TLS, CONNECT, PUB, SUB, recepção `+CMQTTRX*`) |
| `src/adapters/wifi_mqtt_transport.*` | `WifiMqttTransport` | PubSubClient sobre `WiFiClientSecure` |
| `src/adapters/a7670_gnss.*` | `A7670Gnss` | liga o GNSS e interpreta `AT+CGNSSINFO` |
| `src/app/connectivity_manager.*` | `ConnectivityManager` | boot (4G ou Wi-Fi), supervisão a cada 15 s, failover, `ensureMqtt`, publicação unificada |
| `src/app/tracker_service.*` | `TrackerService` | máquina de estados do GNSS e publicação a cada ciclo |
| `src/app/command_processor.*` | `CommandProcessor` | comandos remotos e ACK em `rastreador/ack` |

Para trocar uma peça (outro modem, outro GPS, outro transporte), crie uma classe que implemente a interface correspondente em `src/ports/` e altere apenas a montagem no `rastreador.ino`. A sequência de comandos AT, os tempos, os tópicos e as mensagens de log da v2 são os mesmos da v1.

### 5.4 Inicialização (`setup`)

1. Abre o monitor serial (115200) e registra o modelo da placa (`PRODUCT_MODEL_NAME`).
2. `GpioActuator::begin()` e `ModemAt::setupPins()`: configuram as saídas do projeto (GPIO 17 em nível baixo, GPIO 33 em nível alto), o pino de alimentação do modem quando existir (`BOARD_POWERON_PIN`), reset, PWRKEY e DTR.
3. `ModemAt::powerOn()`: inicia a UART do modem em 115200, aplica reset (100 ms + 2,6 s), pulso no PWRKEY e procura a velocidade do modem (`AutoBaud`, testando 13 velocidades, 10 tentativas cada).
4. `ConnectivityManager::bootConnect()` aguarda o SIM por até **10 s**:
   - **com SIM:** registra na rede e tenta dados móveis (seção 5.5); se falhar, cai para Wi-Fi;
   - **sem SIM:** vai direto para o Wi-Fi.
5. Prepara o cliente MQTT da interface ativa e conecta ao HiveMQ (até 5 tentativas).
6. Marca `systemReady = true` e inicia o primeiro ciclo de GNSS (`TrackerService::begin()`).

Se o modem não responder, ou se não houver internet nem MQTT, o `setup` é encerrado e o dispositivo permanece inativo até ser reiniciado.

### 5.5 Rede celular (4G)

Para cada operadora, na ordem abaixo, o firmware executa a sequência descrita em seguida e para na primeira que funcionar:

| Operadora | APN | Usuário | Senha |
|---|---|---|---|
| VIVO | `zap.vivo.com.br` | `vivo` | `vivo` |
| TIM | `timbrasil.br` | `tim` | `tim` |
| CLARO | `java.claro.com.br` | `Claro` | `Claro` |

1. **Limpeza de estado:** encerra dados anteriores, `AT+CGATT=0`, `AT+CGACT=0,1`, `AT+COPS=2`.
2. **Preparo do rádio:** `AT+CFUN=1`, `AT+CREG=2`, `AT+CGREG=2`, `AT+CEREG=2`, `AT+CNMP=2` (modo automático).
3. **Seleção automática de operadora:** `AT+COPS=0`.
4. **Registro** (até 45 s): aceita "registrado" (rede local) ou "roaming". Se o sinal ficar desconhecido (`CSQ=99`) por 3 leituras seguidas, reinicia o rádio (`AT+CFUN=0` → `AT+CFUN=1`) e repete a seleção de operadora. Se o registro for negado, força nova seleção.
5. **Abertura de dados:** `AT+CGATT=1` e `gprsConnect(APN, usuário, senha)`; confirma com `isGprsConnected()` e registra o IP.

O SIM é verificado (`AT+CPIN?`) antes e durante o registro; se deixar de estar pronto, a tentativa é abortada.

### 5.6 Wi-Fi de contingência

- Modo estação (`WIFI_STA`), com SSID e senha de `secrets.h`;
- espera até **30 s** pela conexão;
- usado quando não há SIM no boot, quando todas as APNs falham ou quando o 4G cai e não se recupera.

### 5.7 Supervisão da rede (a cada 15 s)

| Situação | Ação |
|---|---|
| Em 4G, SIM removido (2 leituras ausentes seguidas, com intervalo mínimo de 4 s) | troca imediata para Wi-Fi |
| Em 4G, link saudável (SIM pronto + registrado + dados ativos) | permanece no 4G |
| Em 4G, link degradado | a cada 20 s: tenta reabrir o 4G; se falhar, troca para Wi-Fi |
| Em Wi-Fi, link saudável | permanece; a cada 30 s verifica se o SIM voltou (2 leituras prontas seguidas) e, se voltou, retorna ao 4G |
| Em Wi-Fi, link perdido | a cada 15 s: tenta reconectar o Wi-Fi; se falhar e houver SIM, troca para 4G |
| Sem interface ativa | tenta 4G (se houver SIM) e depois Wi-Fi |

Em toda troca de interface, o cliente MQTT da interface anterior é encerrado e o da nova é conectado.

### 5.8 MQTT pelo modem (4G)

O A7670 tem cliente MQTT com TLS embutido. O firmware o utiliza por comandos AT:

| Etapa | Comandos |
|---|---|
| Certificado raiz | `AT+CCERTLIST`; se `hivemq_ca.pem` não existir, `AT+CCERTDOWN="hivemq_ca.pem",<tamanho>` e envio do PEM |
| Contexto TLS 0 | `AT+CSSLCFG="sslversion",0,4` (todas as versões) · `"authmode",0,1` (verifica o servidor) · `"ignorelocaltime",0,1` · `"enableSNI",0,1` · `"cacert",0,"hivemq_ca.pem"` |
| Serviço | `AT+CMQTTSTOP` (limpeza) → `AT+CMQTTSTART` |
| Cliente 0 | `AT+CMQTTREL=0` → `AT+CMQTTACCQ=0,"<clientId>",1` (cliente SSL) → `AT+CMQTTSSLCFG=0,0` |
| Conexão | `AT+CMQTTCONNECT=0,"tcp://<servidor>:8883",60,1,"<usuário>","<senha>"` – keepalive 60 s, sessão limpa; sucesso = `+CMQTTCONNECT: 0,0` |
| Publicação | `AT+CMQTTTOPIC` → `AT+CMQTTPAYLOAD` → `AT+CMQTTPUB=0,1,60,0` (QoS 1, não retida); sucesso = `+CMQTTPUB: 0,0` |
| Assinatura | `AT+CMQTTSUBTOPIC=0,<len>,1` → `AT+CMQTTSUB=0`; sucesso = `+CMQTTSUB: 0,0` |
| Recepção | mensagens não solicitadas `+CMQTTRXSTART` → `+CMQTTRXTOPIC` → `+CMQTTRXPAYLOAD` → `+CMQTTRXEND`, montadas em `ModemMqttTransport::processLine` |
| Queda | `+CMQTTDISC` marca a sessão como desconectada; `ConnectivityManager::ensureMqtt` reconecta |
| Encerramento | `AT+CMQTTDISC=0,120` → `AT+CMQTTREL=0` → `AT+CMQTTSTOP` |

- **Client ID:** `ESP32-A7670E-<MAC do ESP32 em hexadecimal>` (identificador único por placa).
- **Ao conectar:** publica `Communication working properly` em `firstAttemptConnection` e assina `rastreador`.
- **Senha fora do log:** no monitor serial, o `AT+CMQTTCONNECT` aparece com a senha mascarada (`********`); o comando enviado ao modem não muda.

### 5.9 MQTT pelo Wi-Fi

- `PubSubClient` sobre `WiFiClientSecure`, com o certificado ISRG Root X1 (`setCACert(kRootCa)`);
- mesmo servidor, porta, credenciais e Client ID do 4G;
- até 5 tentativas por conexão; o `loop()` do cliente é chamado em vários pontos do laço e durante as esperas do modem (`ConnectivityManager::serviceTransport`);
- buffer de mensagem de 512 bytes (`WifiMqttTransport`).

### 5.10 Leitura do GNSS e publicação da posição

Implementada por `TrackerService` (estados) e `A7670Gnss` (comandos AT):

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> PowerOn: novo ciclo (a cada 60 s,<br/>se o MQTT estiver conectado)
    PowerOn --> WaitBeforeRead: CGNSSPWR=0, CGNSSMODE=1,<br/>CGNSSPWR=1 · espera 30 s
    PowerOn --> Idle: falha ao ligar o GNSS
    WaitBeforeRead --> ReadAttempt: tempo de espera esgotado
    ReadAttempt --> Publish: coordenadas válidas
    ReadAttempt --> WaitBeforeRead: sem fix · espera 5 s
    ReadAttempt --> Idle: 60 tentativas sem fix
    Publish --> Idle: publica no tópico rastreador
```

- **Leitura:** `AT+CGNSSINFO`. A resposta é separada por vírgulas e o firmware usa os campos de índice **5** (latitude), **6** (N/S), **7** (longitude) e **8** (E/W), em graus decimais. Sul e oeste tornam o valor negativo. Leituras vazias ou `0,0` são descartadas.
- **Cadência:** um ciclo começa a cada 60 s (contados do início do ciclo anterior), desde que o anterior já tenha terminado. Como o GNSS é religado em todo ciclo e há espera inicial de 30 s, a posição é publicada pelo menos 30 s após o início do ciclo; o intervalo típico entre publicações é de ~60 s e aumenta quando o fix demora.
- **Não bloqueante:** a máquina de estados avança a cada volta do `loop`, sem travar a supervisão de rede nem o MQTT.

### 5.11 Comandos remotos

Mensagens recebidas no tópico `rastreador`:

| Comando (payload) | Ação | Confirmação |
|---|---|---|
| `ligarMotor` | GPIO 17 em nível alto | `status: ok` |
| `desligarMotor` | GPIO 17 em nível baixo | `status: ok` |
| `ligarLed` | GPIO 33 em nível baixo (liga) | `status: ok` |
| `desligarLed` | GPIO 33 em nível alto (desliga) | `status: ok` |
| qualquer outro texto | nenhuma | `status: ignored` |

Ao receber qualquer mensagem, o firmware abre uma **janela de prioridade de 5 s**: durante ela, as tarefas não críticas (supervisão de rede, reconexões, GNSS) ficam suspensas para que o comando seja tratado sem atraso.

### 5.12 Parâmetros de temporização

Todas as constantes ficam em `src/config/app_config.h` (namespace `cfg`).

| Constante | Valor | Uso |
|---|---|---|
| `kGpsIntervalMs` | 60 s | intervalo entre inícios de ciclo de GNSS |
| `kGpsInitialWaitMs` | 30 s | espera após ligar o GNSS |
| `kGpsRetryWaitMs` | 5 s | intervalo entre leituras sem fix |
| `kGpsMaxAttempts` | 60 | leituras por ciclo |
| `kNetworkCheckIntervalMs` | 15 s | supervisão da rede |
| `kMqttReconnectIntervalMs` | 5 s | intervalo mínimo entre reconexões MQTT |
| `kCellularRecoveryIntervalMs` | 20 s | tentativas de recuperar o 4G |
| `kWifiRecoveryIntervalMs` | 15 s | tentativas de recuperar o Wi-Fi |
| `kSimPollIntervalMs` | 4 s | intervalo mínimo entre leituras do SIM na supervisão |
| `kCellularReturnIntervalMs` | 30 s | verificação de retorno ao 4G quando em Wi-Fi |
| `kMqttPriorityHoldMs` | 5 s | janela de prioridade após mensagem recebida |
| `kSimAbsentConfirmThreshold` / `kSimReadyConfirmThreshold` | 2 / 2 | leituras para confirmar remoção/retorno do SIM |
| Registro na rede | 45 s por operadora | `CellularLink::waitForRegistration` |
| `kBootSimWaitMs` | 10 s | espera do SIM no boot |
| `kWifiConnectTimeoutMs` | 30 s | espera pela conexão Wi-Fi |

### 5.13 Logs

- Todas as etapas são registradas no monitor serial com o prefixo `[<millis> ms] [INFO|OK|WARN|ERRO]` e títulos `==== ETAPA ====`.
- Com `#define DUMP_AT_COMMANDS` (ativo por padrão), o tráfego AT entre ESP32 e modem também é espelhado no monitor serial (`StreamDebugger`). Comente essa linha (no `rastreador.ino`) para reduzir o volume de logs.
- A senha do broker não aparece no log (comando `AT+CMQTTCONNECT` mascarado).

### 5.14 Gravação do firmware

1. Copie `secrets.example.h` para `secrets.h`, na mesma pasta, e preencha (seção 7).
2. Confirme a placa selecionada em `utilities.h` (seção 5.1).
3. Abra `dispositivo/rastreador/rastreador.ino` na Arduino IDE (a pasta `src/` é incluída automaticamente), selecione a placa **ESP32 Dev Module** e a porta serial.
4. Compile e grave; abra o monitor serial em 115200 para acompanhar o boot.

---

## 6. Aplicativo móvel (Flutter)

### 6.1 Tecnologias

| Item | Versão / uso |
|---|---|
| Flutter / Dart | Flutter 3.47 (canal stable), Dart 3.13; o projeto é um **workspace Dart** (`workspace:` no `pubspec.yaml`) |
| Build Android | Gradle 9.3.1, Android Gradle Plugin 9.1.0, Kotlin 2.4.0, Java 17 |
| `flutter_bloc` / `equatable` | gerência de estado (BLoC/Cubit) e igualdade de estados |
| `mqtt_client` | cliente MQTT (TLS) |
| `flutter_map` / `latlong2` | motor de mapa por blocos (usado pelo provedor padrão) |
| `sqflite` / `path` | banco **SQLite** local (contas e sessão) |
| `crypto` | HMAC-SHA256 para o PBKDF2 das senhas |
| `shared_preferences` | configurações salvas no aparelho |
| `lottie` | animações vetoriais (4 animações originais do projeto) |
| `flutter_animate` / `animations` | motion design: entradas escalonadas, micro-interações, transições Material Motion |
| `flutter_native_splash` | splash nativa (Android 12+ e anteriores, iOS) |
| `url_launcher` | abertura do link do WhatsApp |
| `bloc_test`, `flutter_test`, `test` | testes unitários |

Identificação: `applicationId`/`namespace` Android `com.example.app`; nome exibido **BoviTrace** (Android e iOS); permissão `INTERNET`.

### 6.2 Arquitetura (microfrontends + Clean Architecture)

O aplicativo é um **shell** que compõe **microfrontends** – pacotes independentes em `aplicativo/packages/`. Cada pacote segue a Clean Architecture (`domain` → `data` → `presentation`) e **nenhum pacote de funcionalidade depende de outro**: todos dependem apenas do `core` (tipos e contratos) e do `ui` (design system compartilhado). Quem liga um módulo ao outro é o shell (`lib/app/`).

```mermaid
flowchart TB
    subgraph SHELL["lib/ – shell"]
        MAIN["main.dart"]
        DEP["app/dependencies.dart<br/>raiz de composição"]
        SPL["app/splash_page.dart<br/>splash animada + sessão"]
        HOME["app/home_page.dart<br/>tela e ligação entre módulos"]
    end
    subgraph PKG["packages/ – microfrontends"]
        TEL["telemetry<br/>MQTT + leitura das posições"]
        MON["monitoring<br/>cerca virtual + sem sinal"]
        ALE["alerts<br/>mensagens + WhatsApp"]
        SET["settings<br/>configurações salvas"]
        MAP["map_kit<br/>mapa agnóstico"]
        AUTH["auth<br/>login e cadastro (SQLite)"]
        UI["ui<br/>design system + Lottie"]
        CORE["core<br/>GeoPoint, TrackerEvent, Result, Logger, Clock"]
    end
    MAIN --> DEP --> SPL --> AUTH
    SPL --> HOME
    HOME --> TEL & MON & ALE & SET & MAP & AUTH
    TEL & MON & ALE & SET & MAP & AUTH --> CORE
    TEL & MON & SET & AUTH --> UI
    TEL -- "posição (TelemetryBloc)" --> HOME
    HOME -- "MonitoringPositionReceived" --> MON
    MON -- "TrackerEvent<br/>(LeftGeofence, TrackerOffline)" --> HOME
    HOME -- "SendTrackerAlert" --> ALE
```

| Pacote | `domain` | `data` | `presentation` |
|---|---|---|---|
| `ui` (`bovitrace_ui`) | tokens (`BoviColors`, `BoviSpace`, `BoviRadius`, `BoviMotion`), tema Material 3 | `assets/lottie/*.json` | `GlassCard`, `AuroraBackground`, `BoviButton`, `BoviTextField`, `StatusPill`, `StatTile`, `SectionHeader`, `BrandMark`, `Pressable`, `BoviLottie`, `BoviRoutes` |
| `auth` (`bovitrace_auth`) | `User`, `AuthValidators`, `AuthRepository`, `AuthDataSource`, `PasswordHasher`, `RegisterUser`, `LoginUser` | `SqfliteAuthDataSource`, `Pbkdf2PasswordHasher`, `LocalAuthRepository` | `AuthCubit`, `LoginPage`, `RegisterPage` |
| `core` (`bovitrace_core`) | `GeoPoint`, `GeoMath` (haversine), `TrackerEvent` (`LeftGeofence`, `ReturnedToGeofence`, `TrackerOffline`), `Result`, `Logger`, `Clock` | – | – |
| `telemetry` | `BrokerConfig`, `ConnectionStatus`, `TelemetryMessage`, `PositionParser` (estratégias por formato), `TelemetryRepository`, `ConnectToBroker`, `DisconnectFromBroker` | `MqttTelemetryRepository` | `TelemetryBloc`; widgets `TelemetryStatusPill`, `PositionTiles`, `LastUpdateLabel`, `RawMessageLine` |
| `monitoring` | `Geofence`, `GeofenceMonitor`, `OfflineWatchdog` | – | `MonitoringBloc` (publica `trackerEvents`); widget `GeofenceCard` |
| `alerts` | `AlertChannel`, `AlertMessageFormatter`, `SendTrackerAlert` | `WhatsAppAlertChannel` | – |
| `settings` | `AppSettings`, `SettingsRepository` | `SharedPreferencesSettingsRepository` | `SettingsCubit`; `SettingsPage` |
| `map_kit` | `MapProvider`, `MapScene`, `MapProviderRegistry` | `TileMapProvider` (classe-base), `OpenStreetMapProvider` | renderização dentro de cada provedor |

Princípios aplicados: **responsabilidade única** (cada classe faz uma coisa), **aberto/fechado** (novos formatos de mensagem, canais de alerta e serviços de mapa entram como novas classes), **inversão de dependência** (BLoCs e casos de uso dependem de interfaces; as implementações são escolhidas só em `dependencies.dart`).

### 6.3 Conexão MQTT

| Parâmetro | Valor |
|---|---|
| Implementação | `MqttTelemetryRepository` (`MqttServerClient.withPort(host, clientId, 8883)`) |
| Segurança | `secure = true`, `SecurityContext.defaultContext` (certificados do sistema) |
| Keepalive / tempo limite | 20 s / 10 s |
| Client ID | `<usuário>-app-<código aleatório>`, fixo enquanto o aplicativo está aberto (dois celulares com o mesmo usuário não se derrubam) |
| Assinatura | tópico configurado (padrão `rastreador`), QoS 0 |
| Formatos aceitos | `CompositePositionParser`: `latitude: X, longitude: Y` → JSON `{"lat":X,"lng":Y}` → `X, Y` (seção 4.3); coordenadas fora de ±90/±180 são descartadas |

**Regras de conexão (v3):**

- **Conectando:** o botão mostra carregamento ("CONECTANDO") e fica bloqueado; novos pedidos são ignorados (`TelemetryBloc`).
- **Conectado:** conectar fica bloqueado – só é possível **desconectar**; os campos do broker ficam somente leitura. Para trocar de broker, desconecte, altere e conecte de novo.
- **Conexões substituídas:** cada conexão tem um número de geração; uma tentativa antiga que termina depois de substituída é encerrada sozinha e eventos de clientes antigos são ignorados (evita a derrubada da sessão nova por Client ID repetido).
- O aplicativo **não conecta sozinho** ao abrir: use **Conectar** no painel ou nas configurações.

### 6.4 Cerca virtual (área de atuação)

- **Regra:** `GeofenceMonitor` (pacote `monitoring`, domínio puro).
- **Centro:** definido pela **primeira posição recebida** ou, a qualquer momento, pelo botão **USAR POSIÇÃO ATUAL COMO CENTRO**.
- **Raio:** configurável em metros (padrão **500 m**; valores inválidos ou ≤ 0 voltam para 500).
- **Cálculo:** distância geodésica pela fórmula de haversine (`GeoMath.distanceMeters`).
- **Alerta de saída:** **um** `LeftGeofence` por saída; o alerta é rearmado quando o animal volta (`ReturnedToGeofence`), quando o centro é redefinido ou a cada nova conexão.
- **Desenho:** círculo ciano em metros reais (`CircleLayer`), marcador amarelo no centro e marcador ciano na posição atual.

### 6.5 Alerta de ausência de comunicação

- `OfflineWatchdog` é avaliado a cada **5 s** enquanto o aplicativo está conectado ao broker.
- Se passar de **60 s** desde a última posição válida, gera **um** `TrackerOffline` ("o tópico ... está desconectado", com a última localização conhecida).
- O alerta é rearmado quando chega uma nova posição ou a cada nova conexão.

### 6.6 Envio do alerta pelo WhatsApp

- `SendTrackerAlert` formata a mensagem (`AlertMessageFormatter`) e a entrega pelo canal configurado (`WhatsAppAlertChannel`).
- O número é reduzido aos dígitos (`WhatsAppAlertChannel.sanitizePhone`) e deve incluir **DDI e DDD** (ex.: `5581999999999`).
- O aplicativo abre `https://wa.me/<número>?text=<mensagem>` no WhatsApp, com a mensagem pronta; o envio é concluído pelo usuário.
- Sem telefone cadastrado, aparece "Defina o telefone de notificação para enviar alertas".
- Para outro canal (SMS, e-mail, push), crie uma classe que implemente `AlertChannel` e troque-a em `dependencies.dart`.

Mensagens geradas:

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

### 6.7 Interface e navegação (v3)

```mermaid
flowchart LR
    NS["Splash nativa<br/>(logotipo)"] --> SP["Splash animada<br/>pino Lottie + marca"]
    SP -- "sessão lembrada" --> H["Início<br/>(mapa + painel)"]
    SP -- "sem sessão" --> L["Login"]
    L -- "Criar conta" --> R["Cadastro"]
    R -- "sucesso (animação)" --> H
    L -- "entrar" --> H
    H -- "⚙" --> C["Configurações"]
    C -- "Sair da conta" --> L
```

| Tela | Conteúdo e movimento |
|---|---|
| Splash nativa | fundo `#07111F` com o pino da marca (Android 12+ e anteriores, iOS) |
| Splash animada | o pino cai e quica (Lottie), a marca surge com brilho; enquanto isso a sessão é restaurada (mínimo de 2,6 s) |
| Login | fundo "aurora" animado, pino Lottie, cartão de vidro com e-mail e senha; erro faz o cartão tremer; transição lateral para o cadastro |
| Cadastro | nome, e-mail, senha com **medidor de força animado** e confirmação; validação por campo; ao concluir, animação Lottie de sucesso |
| Início | mapa em **tela cheia**; barra de vidro com avatar (iniciais), saudação e estado **ONLINE/CONECTANDO/OFFLINE** (ponto pulsante); botões flutuantes **definir centro** e **centralizar**; **painel deslizante** com "atualizado há…", latitude/longitude, cartão da cerca (dentro/fora, distância, raio) e a última mensagem; convite "Sem conexão" com radar Lottie |
| Marcador | ondas de radar (Lottie) ao redor do ponto; fica **vermelho** fora da cerca, assim como a borda do círculo |
| Alertas no app | banner de vidro com o Lottie de alerta, vibração e tremor; some em 8 s ou ao deslizar para cima |
| Configurações | seções em cartões: **Conexão** (estado, campos, Conectar/Desconectar), **Cerca virtual** (raio por controle deslizante de 50 m a 5 km), **Alertas** (telefone), **Mapa** (serviço) e **Conta** (dados e "Sair") |

Raio, telefone e serviço de mapa são **salvos na hora**; os dados do broker são salvos ao conectar. A senha do broker não é salva (seção 7).

### 6.8 Mapa agnóstico (vários serviços, inclusive pagos)

O aplicativo não depende de um serviço de mapa específico. O contrato é a classe abstrata `MapProvider` (pacote `map_kit`); a tela entrega a ela uma `MapScene` (posição, cerca) e o provedor decide como desenhar.

- **Serviços por blocos** (MapTiler, Mapbox, Esri, Thunderforest, Stadia...): basta **estender `TileMapProvider`** informando URL, atribuição e chave.
- **Motores próprios** (ex.: Google Maps): estender `MapProvider` e implementar `buildMap`.
- **Registro:** inclua o provedor na lista do `MapProviderRegistry` em `lib/app/dependencies.dart`; ele passa a aparecer em **Serviço de mapa**. Provedores sem chave (`requiresMissingKey`) não são usados – o aplicativo volta ao OpenStreetMap.

```dart
// Exemplo: serviço pago por blocos (a chave fica em secrets.dart).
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

O provedor padrão `OpenStreetMapProvider` segue a política de uso do OSM: atribuição visível ("© OpenStreetMap contributors") e identificação do aplicativo.

### 6.9 Compilação, testes e execução

```bash
cd aplicativo
cp lib/secrets.example.dart lib/secrets.dart   # e preencha (seção 7)
flutter pub get                                # resolve o workspace inteiro
flutter analyze                                # análise estática (sem avisos)
(cd packages/core && dart test)                # testes de cada pacote
(cd packages/telemetry && flutter test)        # idem: ui, auth, monitoring, alerts, map_kit, settings
flutter run                                    # celular conectado por USB
flutter build apk --release                    # gera o APK Android
```

Testes unitários (50): formatos de posição, BLoC de telemetria (inclusive toques repetidos em conectar e bloqueio quando conectado), cerca virtual, alerta de ausência de dados, `MonitoringBloc`, mensagens e link do WhatsApp, registro de mapas, configurações, validações e PBKDF2 (vetores de referência), cadastro/login/sessão/logout e a leitura das 4 animações Lottie.

> Em redes com inspeção de HTTPS (certificado corporativo), o Gradle pode falhar com `PKIX path building failed`. Rode o build usando os certificados do Windows: `JAVA_TOOL_OPTIONS=-Djavax.net.ssl.trustStoreType=Windows-ROOT`.

Para regenerar a splash nativa após trocar o logotipo em `assets/branding/`: `dart run flutter_native_splash:create`.

### 6.10 Design system e motion design

O pacote `ui` concentra a identidade visual, compartilhada por todos os microfrontends:

| Elemento | Definição |
|---|---|
| Cores | fundo `#07111F`, superfícies `#0E1B2E`/`#15253D`, menta `#64FFDA` (marca), violeta `#7C83FF`, sucesso `#3DDC97`, atenção `#FFC857`, perigo `#FF5C7A`; gradiente da marca menta → violeta |
| Forma | raios de 12/18/24/32; vidro (desfoque + translucidez + borda clara); grade de 4 pt |
| Tipografia | Material 3 com pesos 600–900 e números tabulares nos indicadores |
| Movimento | tempos de 160/320/600 ms; curva "emphasized" (0.2, 0, 0, 1) para entradas; escalonamento de 70 ms |
| Transições | Material Motion: *fade through* (splash → login → início), *shared axis* horizontal (login ⇄ cadastro) e vertical (início → configurações) |
| Micro-interações | botões encolhem ao toque e vibram de leve (`Pressable`); campos brilham no foco; valores trocam com deslize; ponto de estado pulsa |

Animações Lottie **originais** (`packages/ui/assets/lottie/`, geradas por código, sem arquivos de terceiros):

| Arquivo | Uso |
|---|---|
| `pin.json` | pino que cai, quica e flutua – marca do app (splash e login) |
| `radar.json` | ondas concêntricas – marcador do rastreador e convite de conexão |
| `success.json` | círculo desenhado + check – cadastro concluído e retorno à cerca |
| `alert.json` | anel pulsante com exclamação – banner de alerta |

### 6.11 Contas e autenticação local (SQLite)

- **Onde:** banco `bovitrace.db` (SQLite, `sqflite`) na pasta de dados do aplicativo; nada é enviado para servidores.
- **Tabelas:** `users(id, name, email UNIQUE, password_hash, salt, created_at)` e `session(id = 1, user_id, started_at)` (sessão lembrada).
- **Senhas:** nunca guardadas em texto; **PBKDF2-HMAC-SHA256** com 60.000 iterações, sal aleatório de 16 bytes e comparação em tempo constante; o cálculo roda em outro *isolate* para não travar a tela.
- **Regras:** nome com 3+ letras; e-mail válido e único (gravado em minúsculas); senha com 8+ caracteres combinando letras e números.
- **Login:** a mesma mensagem ("E-mail ou senha incorretos") para e-mail inexistente e senha errada.
- **Sessão:** lembrada até "Sair da conta"; a splash a restaura e abre direto o início.

---

## 7. Configuração de credenciais

As credenciais **não ficam no repositório**. Cada parte tem um modelo versionado e um arquivo local ignorado pelo Git (`.gitignore`):

| Parte | Modelo (versionado) | Arquivo local (não versionado) | Conteúdo |
|---|---|---|---|
| Dispositivo | `dispositivo/rastreador/secrets.example.h` | `dispositivo/rastreador/secrets.h` | `WIFI_SSID`, `WIFI_PASSWORD`, `MQTT_SERVER`, `MQTT_USER`, `MQTT_PASSWORD` |
| Aplicativo | `aplicativo/lib/secrets.example.dart` | `aplicativo/lib/secrets.dart` | `kMqttHost`, `kMqttUser`, `kMqttPassword` (valores iniciais dos campos de configuração) |

```cpp
// secrets.h
#define WIFI_SSID      "nome-da-rede"
#define WIFI_PASSWORD  "senha-da-rede"
#define MQTT_SERVER    "<cluster>.s2.eu.hivemq.cloud"
#define MQTT_USER      "<usuario>"
#define MQTT_PASSWORD  "<senha>"
```

No aplicativo, endereço, usuário e senha iniciais vêm de `secrets.dart`, e o tópico inicial é `rastreador`. Endereço, usuário, tópico, raio, telefone e serviço de mapa alterados na tela de configuração **ficam salvos no aparelho** (`shared_preferences`). A **senha nunca é gravada**: vem sempre de `secrets.dart` e, se alterada na tela, vale só até o aplicativo ser fechado.

As **contas de usuário** do aplicativo (login) são locais de cada aparelho, guardadas em SQLite com a senha protegida por PBKDF2 (seção 6.11); elas não têm relação com o usuário do broker MQTT.

---

## 8. Manual de operação

### 8.1 Preparação (uma vez)

1. No HiveMQ Cloud, crie (ou use) o cluster e um usuário com permissão de publicar e assinar `rastreador`, `rastreador/ack` e `firstAttemptConnection`.
2. Preencha `secrets.h` e `secrets.dart` (seção 7).
3. Insira na placa um chip com plano de dados ativo (Vivo, TIM ou Claro) e sem PIN.
4. Grave o firmware (seção 5.14) e instale o aplicativo (seção 6.8).

### 8.2 Uso

1. Ligue o dispositivo em local com vista do céu (o primeiro fix pode levar alguns minutos).
2. No monitor serial (opcional), confirme as etapas `Conexão 4G ativa em <operadora>` (ou `Wi-Fi conectado`), `MQTT(S) conectado ao HiveMQ Cloud` e, depois, `GPS com coordenadas válidas`.
3. Abra o aplicativo; na primeira vez, toque em **Criar conta** (nas próximas, a sessão é lembrada).
4. Em **Configurações** (ícone no canto superior direito), confira o broker e o tópico, ajuste o **raio** e informe o **telefone** com DDI.
5. Toque em **CONECTAR**. O botão mostra o carregamento e o estado muda para **ONLINE**. Os valores ficam salvos para as próximas aberturas.
6. Aguarde a primeira posição. Ela vira o centro da cerca; para mudar o centro, posicione o dispositivo e toque em **USAR POSIÇÃO ATUAL COMO CENTRO**.
7. Mantenha o aplicativo aberto: ao sair da área ou ao ficar 60 s sem dados, o WhatsApp abre com o alerta pronto para envio.

### 8.3 Teste rápido sem o dispositivo

Com um cliente MQTT qualquer (por exemplo, o *Web Client* do HiveMQ Cloud), publique em `rastreador`:

```
latitude: -7.5612345, longitude: -35.0012345
```

O ponto aparece no mapa do aplicativo. Publicar em seguida uma coordenada distante mais do que o raio dispara o alerta de saída da área.

---

## 9. Diagnóstico e solução de problemas

| Sintoma / mensagem no monitor serial | Causa provável | O que fazer |
|---|---|---|
| `Falha no AutoBaud` | modem sem alimentação ou placa errada em `utilities.h` | confira a seleção da placa e a alimentação; reinicie |
| `SIM não disponível no boot` | chip ausente, mal encaixado ou com PIN | reencaixe o chip; remova o PIN em um celular |
| `CSQ=99 detectado` repetidamente | sem sinal celular / antena desconectada | verifique a antena LTE; o firmware reinicia o rádio automaticamente |
| `Registro na rede falhou antes da APN ...` | sem cobertura da operadora | aguarde a próxima operadora da lista ou use Wi-Fi |
| `Falha no gprsConnect()` | APN incorreta ou plano sem dados | confira o plano; ajuste a tabela `apns[]` se usar outra operadora |
| `Falha em AT+CCERTDOWN` / `Root CA indisponível no modem` | falha ao gravar o certificado | reinicie; o firmware tenta gravar novamente |
| `CMQTTCONNECT retornou erro` / `Falha MQTT Wi-Fi. rc=...` | credenciais ou endereço do broker incorretos | confira `secrets.h` e o usuário no HiveMQ |
| `GNSS ligado, porém ainda sem coordenadas válidas` | sem fix | leve o dispositivo para área aberta; o ciclo tenta por até ~5 min |
| App em **OFFLINE** após conectar | dados de conexão errados ou sem internet | confira endereço, usuário e senha; veja a mensagem exibida na parte inferior da tela |
| App não recebe posições | tópico diferente do publicado | use `rastreador` no campo "Tópico de Escuta" |
| WhatsApp não abre | telefone vazio ou sem DDI | informe o número completo, ex.: `5581999999999` |
| Mapa volta para o OpenStreetMap | serviço escolhido sem chave configurada | informe a chave do serviço em `secrets.dart` e no provedor (seção 6.8) |
| Botão **CONECTAR** bloqueado | o aplicativo já está conectado ou conectando | aguarde; para trocar o broker, toque em **DESCONECTAR** antes |
| Esqueceu a senha da conta do app | as contas são locais e não há recuperação | limpe os dados do aplicativo (Configurações do Android → Apps → BoviTrace → Armazenamento) e crie outra conta |

Comandos AT úteis para diagnóstico manual estão em `dispositivo/rastreador/readme.md`.

---

## 10. Limitações conhecidas

- **Alertas dependem do aplicativo aberto:** não há serviço em segundo plano nem notificação push; o WhatsApp é aberto com a mensagem pronta e o envio é confirmado pelo usuário.
- **Sem alerta por SMS** e **sem sensor de violação** dedicado: a violação é inferida pela ausência de dados (60 s).
- **Um dispositivo por vez:** o aplicativo acompanha um tópico; não há histórico de trajetos.
- **Alerta de ausência de dados x cadência do dispositivo:** o limite de 60 s do aplicativo é próximo do intervalo de publicação (~60 s + tempo de fix), o que pode gerar alertas falsos quando o fix demora.
- **Energia:** o firmware não mede a bateria nem usa modos de economia; o GNSS é religado a cada ciclo.
- **Saídas legadas:** os comandos `ligarMotor`/`ligarLed` (GPIO 17 e 33) são herança de um projeto anterior e não têm função no rastreador.
- **Identidade do aplicativo:** o pacote Android ainda é `com.example.app`.
- **Contas locais:** as contas do aplicativo ficam só no aparelho, sem sincronização nem recuperação de senha.
- **Conexão manual:** o aplicativo não conecta ao broker automaticamente ao abrir.
- **O dispositivo assina o mesmo tópico em que publica:** as próprias posições (e as de teste) chegam a ele como "comandos" e são respondidas com ACK `ignored` em `rastreador/ack`; isso não afeta o funcionamento, mas gera tráfego extra.
- **Broker:** o plano **HiveMQ Cloud Serverless** usado no protótipo será **desativado pela HiveMQ em 31/12/2026**; é preciso migrar para outro broker MQTT e atualizar `secrets.h` e `secrets.dart`.

---

## 11. Próximos passos

1. **Segunda etapa:** adaptar o dispositivo ao formato de brinco e implantá-lo no animal com o auxílio de pessoal técnico especializado.
2. Alerta por SMS e sensor dedicado de violação do dispositivo.
3. Leitura de bateria (`BOARD_BAT_ADC_PIN` na T-A7670) e modo de economia de energia, para testes de autonomia.
4. Invólucro impresso em 3D e replicação do protótipo nas placas T-A7670SA.
5. Aplicativo com vários animais, histórico de trajetos e notificações em segundo plano.
6. Migração do broker MQTT (fim do HiveMQ Cloud Serverless em 31/12/2026).
7. Testes em campo com produtores da região.

---

## 12. Manutenção desta documentação

Este README e o [Manual do Usuário](MANUAL_DO_USUARIO.md) descrevem o código **exatamente como está publicado** neste repositório. Toda alteração no firmware (`dispositivo/`) ou no aplicativo (`aplicativo/`) deve ser acompanhada da atualização das seções correspondentes dos dois documentos – tópicos, formatos de mensagem, pinos, temporizações, telas, comportamento dos alertas e limitações.

### Histórico de versões

| Versão | Data | Mudanças |
|---|---|---|
| v1 | 04/2026 | firmware em arquivo único (4G/Wi-Fi, MQTT, GNSS) e aplicativo em tela única |
| v2 | 12/2026 | firmware em camadas (SOLID/Clean Architecture, `src/`); aplicativo em microfrontends com `flutter_bloc`; mapa agnóstico (`MapProvider`, padrão OpenStreetMap com atribuição); configurações salvas no aparelho; senha mascarada no log do modem; build Android atualizado (Gradle 9.3.1, AGP 9.1.0, Kotlin 2.4.0); 34 testes unitários |
| v3 | 12/2026 | aplicativo redesenhado com design system próprio (`ui`) e motion design (Lottie originais, Material Motion, micro-interações); splash nativa e animada; login e cadastro locais em SQLite com PBKDF2 (`auth`); mapa em tela cheia com painel deslizante, marcador animado e banner de alertas; configurações em página inteira; conexão com carregamento, bloqueio quando conectado e Client ID único; 50 testes unitários |

---

**Projeto:** AgroLab CRIA – Laboratório Maker para Desenvolvimento de Tecnologias Inteligentes Aplicadas à Segurança no Agronegócio · FACEPE ARC-0632-1.03/26 · Edital FACEPE nº 19/2026 – Espaços CRIA
**Instituição:** Escola Técnica Estadual Aderico Alves de Vasconcelos (ETEAAV) – Goiana-PE
**Coordenação:** Prof. Danilo Monteiro Souza
