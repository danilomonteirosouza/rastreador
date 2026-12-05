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
| **Aplicação** | Aplicativo **Flutter** (Android e iOS) | Mostra o animal no mapa, desenha a cerca virtual e alerta o produtor pelo WhatsApp |

Fluxo resumido: o dispositivo lê o GNSS a cada ciclo de ~1 minuto → publica `latitude: X, longitude: Y` no tópico `rastreador` → o aplicativo, inscrito no mesmo tópico, atualiza o mapa, calcula a distância até o centro da cerca e, se o animal sair da área ou o dispositivo parar de transmitir por 60 s, abre o WhatsApp com a mensagem de alerta.

---

## 2. Arquitetura

### 2.1 Visão de componentes

```mermaid
flowchart LR
    subgraph DISP["Dispositivo – LilyGO T-Call A7670E"]
        GNSS["GNSS integrado<br/>(AT+CGNSSINFO)"]
        MODEM["Modem SIMCom A7670E<br/>LTE Cat-1 + GSM"]
        ESP["ESP32<br/>firmware rastreador.ino"]
        WIFI["Wi-Fi do ESP32<br/>(contingência)"]
        GNSS --- MODEM
        ESP <-- "UART (SerialAT)<br/>comandos AT" --> MODEM
        ESP --- WIFI
    end

    subgraph NUVEM["Nuvem"]
        BROKER["HiveMQ Cloud<br/>MQTT sobre TLS :8883<br/>autenticação usuário/senha"]
    end

    subgraph CEL["Celular do produtor"]
        APP["Aplicativo Flutter<br/>(mqtt_client)"]
        MAPA["Mapa OpenStreetMap<br/>(flutter_map)"]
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
├── README.md                         ← esta documentação
├── .gitignore                        ← ignora os arquivos de credenciais locais
├── dispositivo/
│   └── rastreador/                   ← sketch Arduino (a pasta tem o mesmo nome do .ino)
│       ├── rastreador.ino            ← firmware do dispositivo
│       ├── utilities.h               ← mapa de pinos das placas LilyGO (seleção da placa)
│       ├── secrets.example.h         ← modelo de credenciais (copiar para secrets.h)
│       └── readme.md                 ← comandos AT básicos de diagnóstico
└── aplicativo/                       ← projeto Flutter
    ├── pubspec.yaml / pubspec.lock   ← dependências
    ├── lib/
    │   ├── main.dart                 ← todo o aplicativo (tela única)
    │   └── secrets.example.dart      ← modelo de credenciais (copiar para secrets.dart)
    └── android/ ios/ web/ windows/ linux/ macos/   ← projetos de plataforma gerados pelo Flutter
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
| IDE | Arduino IDE 2.x (ou PlatformIO) com o pacote de placas **ESP32 (Espressif)** |
| Placa na IDE | módulo ESP32 compatível com a LilyGO (ex.: *ESP32 Dev Module* / *ESP32 Wrover Module*) |
| Bibliotecas | **TinyGSM** com suporte a `TINY_GSM_MODEM_A7670` (versão distribuída no repositório de exemplos LilyGO-T-A76XX), **PubSubClient**, **StreamDebugger**; `WiFi` e `WiFiClientSecure` vêm com o pacote ESP32 |
| Driver USB-serial | conforme o conversor da placa (CH340/CH9102) |
| Monitor serial | **115200 baud** |

### 5.3 Organização do firmware

O firmware é um único sketch (`rastreador.ino`) organizado por blocos:

| Bloco | Funções principais | Responsabilidade |
|---|---|---|
| Log | `logInfo`, `logOk`, `logWarn`, `logErr`, `logStep` | mensagens com carimbo de tempo `[millis ms]` no monitor serial |
| AT | `sendATExpect*`, `waitForResponseContains`, `AutoBaud` | envio de comandos AT e espera de respostas; descoberta automática da velocidade do modem |
| Modem | `setupPins`, `initModem` | reset e pulso de liga do modem; leitura de `getModemInfo()` |
| SIM | `getSimStatusFromAT`, `waitForSimReady`, `detectConfirmedSimRemoval`, `detectConfirmedSimReady` | estado do chip (`AT+CPIN?`) com filtro anti-ruído (debounce) |
| Rádio/rede | `configureRadioBeforeRegistration`, `forceAutomaticOperatorSelection`, `waitForNetworkRegistration`, `recoverRadioFromUnknownSignal`, `cleanNetworkStateBeforeApn`, `reattachPacketDomain` | preparo do rádio, registro na rede e recuperação |
| Dados móveis | `connectGsmWithApn`, `connectCellularWithFallback` | abertura de dados com as APNs de Vivo, TIM e Claro |
| Wi-Fi | `connectWifiFallback`, `isWifiLinkHealthy`, `disconnectWifi` | conexão de contingência |
| TLS no modem | `ensureRootCertificateInModem`, `uploadCertificateToModem`, `gsmMqttConfigureTls` | grava o certificado raiz no modem e configura o contexto SSL |
| MQTT 4G | `gsmMqttStartService`, `gsmMqttAcquireClient`, `gsmMqttConnectBroker`, `gsmMqttPublish`, `gsmMqttSubscribe`, `connectMqttGsmFull` | cliente MQTT(S) nativo do A7670 (`AT+CMQTT*`) |
| MQTT Wi-Fi | `prepareWifiMqttClient`, `connectMqttWifi`, `wifi_mqtt_callback` | PubSubClient sobre `WiFiClientSecure` |
| Unificação | `publishMessageUnified`, `mqttConnectedUnified`, `connectMqttUnified`, `ensureMqtt` | mesma interface de publicação/reconexão para 4G e Wi-Fi |
| Recepção 4G | `pollModemUrc`, `processModemLine` | lê as mensagens recebidas pelo modem (`+CMQTTRX*`) |
| Comandos | `handleIncomingCommand`, `publishAck` | executa comandos e publica a confirmação |
| Supervisão | `superviseNetwork`, `switchToWifiWithLogs`, `switchToCellularWithLogs` | verifica a saúde do link e faz a troca 4G ↔ Wi-Fi |
| GNSS | `gpsPowerOn`, `readGps`, `startGpsPublishCycle`, `processGpsPublisher`, `publishGpsPayload` | máquina de estados de leitura e publicação da posição |

### 5.4 Inicialização (`setup`)

1. Abre o monitor serial (115200) e registra o modelo da placa (`PRODUCT_MODEL_NAME`).
2. `setupPins()`: configura as saídas do projeto (GPIO 17 em nível baixo, GPIO 33 em nível alto), o pino de alimentação do modem quando existir (`BOARD_POWERON_PIN`), reset, PWRKEY e DTR.
3. `initModem()`: inicia a UART do modem em 115200, aplica reset (100 ms + 2,6 s), pulso no PWRKEY e procura a velocidade do modem (`AutoBaud`, testando 13 velocidades, 10 tentativas cada).
4. Aguarda o SIM por até **10 s**:
   - **com SIM:** registra na rede e tenta dados móveis (seção 5.5); se falhar, cai para Wi-Fi;
   - **sem SIM:** vai direto para o Wi-Fi.
5. Prepara o cliente MQTT da interface ativa e conecta ao HiveMQ (até 5 tentativas).
6. Marca `systemReady = true` e inicia o primeiro ciclo de GNSS.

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
| Recepção | mensagens não solicitadas `+CMQTTRXSTART` → `+CMQTTRXTOPIC` → `+CMQTTRXPAYLOAD` → `+CMQTTRXEND`, montadas em `processModemLine` |
| Queda | `+CMQTTDISC` marca a sessão como desconectada; `ensureMqtt` reconecta |
| Encerramento | `AT+CMQTTDISC=0,120` → `AT+CMQTTREL=0` → `AT+CMQTTSTOP` |

- **Client ID:** `ESP32-A7670E-<MAC do ESP32 em hexadecimal>` (identificador único por placa).
- **Ao conectar:** publica `Communication working properly` em `firstAttemptConnection` e assina `rastreador`.

### 5.9 MQTT pelo Wi-Fi

- `PubSubClient` sobre `WiFiClientSecure`, com o certificado ISRG Root X1 (`setCACert(root_ca)`);
- mesmo servidor, porta, credenciais e Client ID do 4G;
- até 5 tentativas por conexão; `wifiMqttClient.loop()` é chamado em vários pontos do laço (`mqttLoopSafe`);
- buffer de mensagem de 512 bytes (`MSG_BUFFER_SIZE`).

### 5.10 Leitura do GNSS e publicação da posição

```mermaid
stateDiagram-v2
    [*] --> GPS_IDLE
    GPS_IDLE --> GPS_POWER_ON: novo ciclo (a cada 60 s,<br/>se o MQTT estiver conectado)
    GPS_POWER_ON --> GPS_WAIT_BEFORE_READ: CGNSSPWR=0, CGNSSMODE=1,<br/>CGNSSPWR=1 · espera 30 s
    GPS_POWER_ON --> GPS_IDLE: falha ao ligar o GNSS
    GPS_WAIT_BEFORE_READ --> GPS_READ_ATTEMPT: tempo de espera esgotado
    GPS_READ_ATTEMPT --> GPS_PUBLISH: coordenadas válidas
    GPS_READ_ATTEMPT --> GPS_WAIT_BEFORE_READ: sem fix · espera 5 s
    GPS_READ_ATTEMPT --> GPS_IDLE: 60 tentativas sem fix
    GPS_PUBLISH --> GPS_IDLE: publica no tópico rastreador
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

| Constante | Valor | Uso |
|---|---|---|
| `gpsInterval` | 60 s | intervalo entre inícios de ciclo de GNSS |
| `gpsInitialWaitMs` | 30 s | espera após ligar o GNSS |
| `gpsRetryWaitMs` | 5 s | intervalo entre leituras sem fix |
| `gpsMaxAttempts` | 60 | leituras por ciclo |
| `networkCheckInterval` | 15 s | supervisão da rede |
| `mqttReconnectInterval` | 5 s | intervalo mínimo entre reconexões MQTT |
| `cellularRecoveryInterval` | 20 s | tentativas de recuperar o 4G |
| `wifiRecoveryInterval` | 15 s | tentativas de recuperar o Wi-Fi |
| `simPollInterval` | 4 s | intervalo mínimo entre leituras do SIM na supervisão |
| `cellularReturnInterval` | 30 s | verificação de retorno ao 4G quando em Wi-Fi |
| `mqttPriorityHoldMs` | 5 s | janela de prioridade após mensagem recebida |
| `simAbsentConfirmThreshold` / `simReadyConfirmThreshold` | 2 / 2 | leituras para confirmar remoção/retorno do SIM |
| Registro na rede | 45 s por operadora | `waitForNetworkRegistration` |
| Espera do SIM no boot | 10 s | `waitForSimReady` |
| Conexão Wi-Fi | 30 s | `connectWifiFallback` |

### 5.13 Logs

- Todas as etapas são registradas no monitor serial com o prefixo `[<millis> ms] [INFO|OK|WARN|ERRO]` e títulos `==== ETAPA ====`.
- Com `#define DUMP_AT_COMMANDS` (ativo por padrão), o tráfego AT entre ESP32 e modem também é espelhado no monitor serial (`StreamDebugger`). Comente essa linha para reduzir o volume de logs.

### 5.14 Gravação do firmware

1. Copie `secrets.example.h` para `secrets.h`, na mesma pasta, e preencha (seção 7).
2. Confirme a placa selecionada em `utilities.h` (seção 5.1).
3. Abra `dispositivo/rastreador/rastreador.ino` na Arduino IDE, selecione a placa ESP32 e a porta serial.
4. Compile e grave; abra o monitor serial em 115200 para acompanhar o boot.

---

## 6. Aplicativo móvel (Flutter)

### 6.1 Tecnologias

| Item | Versão (conforme `pubspec.yaml` / `pubspec.lock`) |
|---|---|
| Dart SDK | restrição `^3.5.4` no `pubspec.yaml`; o `pubspec.lock` atual exige Dart ≥ 3.9 e Flutter ≥ 3.24 |
| `mqtt_client` | 10.5.1 – cliente MQTT (TLS) |
| `flutter_map` | 7.0.2 – mapa com blocos do OpenStreetMap |
| `latlong2` | 0.9.1 – coordenadas e cálculo de distância |
| `url_launcher` | 6.3.1 – abertura do link do WhatsApp |
| `lottie` | 2.7.0 – declarado, não utilizado no código atual |
| `typed_data` | 1.4.0 – declarado |
| `cupertino_icons` | 1.0.8 |

Identificação Android atual: `applicationId` e `namespace` `com.example.app`; permissão `INTERNET`.

### 6.2 Organização do código

Todo o aplicativo está em `aplicativo/lib/main.dart`:

| Elemento | Papel |
|---|---|
| `SubmarineApp` | `MaterialApp` com tema escuro (título interno "Submarine Command") |
| `MainCommandCenter` / `_MainCommandCenterState` | tela única "CENTRAL DE COMANDO": mapa, painel de dados e folha de configuração |
| `_connectMqtt` / `_disconnectMqtt` | conexão com o broker |
| `_subscribeToTopic` | assinatura e tratamento das mensagens recebidas |
| `_processCoordinates` / `_processFallback` | interpretação dos três formatos de posição (seção 4.3) |
| `_handleValidCoordinate` | registra o horário da última posição, define o centro inicial da cerca, atualiza o mapa e verifica a área |
| `_checkAreaStatus` | cálculo da distância ao centro e alerta de saída da área |
| `_startOfflineMonitor` | alerta de ausência de dados |
| `_sendWhatsAppAlert` | montagem e abertura do link `wa.me` |
| `_buildCirclePoints` | polígono de 120 pontos que desenha a cerca no mapa |

### 6.3 Conexão MQTT

| Parâmetro | Valor |
|---|---|
| Cliente | `MqttServerClient.withPort(host, clientId, 8883)` |
| Segurança | `secure = true`, `SecurityContext.defaultContext` (certificados do sistema) |
| Keepalive | 20 s |
| Tempo limite de conexão | 10 s |
| Client ID | igual ao **usuário** informado na configuração |
| Assinatura | tópico configurado (padrão `rastreador`), QoS 0 |

> Como o Client ID é o nome de usuário, dois celulares conectados ao mesmo tempo com o mesmo usuário derrubam a sessão um do outro.

### 6.4 Cerca virtual (área de atuação)

- **Centro:** definido automaticamente pela **primeira posição recebida** ou, a qualquer momento, pelo botão **USAR POSIÇÃO ATUAL COMO CENTRO**.
- **Raio:** configurável em metros (padrão **500 m**; valores inválidos ou ≤ 0 voltam para 500).
- **Cálculo:** distância geodésica (`Distance` do `latlong2`) entre o centro e a posição atual.
- **Alerta de saída:** quando a distância passa do raio, é enviado **um** alerta; um novo alerta só ocorre depois que o animal voltar para dentro da área.
- **Desenho:** círculo ciano no mapa; marcador amarelo no centro e marcador ciano na posição atual.

### 6.5 Alerta de ausência de comunicação

- Um temporizador verifica a cada **5 s** o tempo desde a última posição válida.
- Se passar de **60 s**, envia **um** alerta "o tópico ... está desconectado", com a última localização conhecida.
- O alerta é rearmado quando chega uma nova posição.
- Esse alerta sinaliza falha, desligamento ou violação do dispositivo.

### 6.6 Envio do alerta pelo WhatsApp

- O número cadastrado é reduzido aos dígitos (`_sanitizePhone`) e deve incluir **DDI e DDD** (ex.: `5581999999999`).
- O aplicativo abre `https://wa.me/<número>?text=<mensagem>` no WhatsApp (`LaunchMode.externalApplication`), com a mensagem pronta.
- O envio é concluído pelo usuário no WhatsApp.
- Sem telefone cadastrado, o aplicativo exibe "Defina o telefone de notificação para enviar alertas".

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

### 6.7 Interface

| Área | Conteúdo |
|---|---|
| Barra superior | título **CENTRAL DE COMANDO** e ícone de engrenagem (verde quando conectado) que abre a configuração |
| Mapa (3/4 da tela) | OpenStreetMap; ao chegar uma posição, centraliza com zoom 15 |
| Painel inferior | estado **ONLINE/OFFLINE**, latitude e longitude (7 casas), raio, centro da área e a última mensagem bruta recebida |
| Folha de configuração | Endereço HiveMQ, Usuário, Senha, Tópico de Escuta, Raio de atuação (m), Telefone de notificação (com DDI); botões **USAR POSIÇÃO ATUAL COMO CENTRO**, **CONECTAR/RECONECTAR SISTEMA** e **DESCONECTAR** |

O botão de conexão mostra **RECONECTAR SISTEMA** sempre que algum campo da configuração for alterado.

### 6.8 Compilação e execução

```bash
cd aplicativo
cp lib/secrets.example.dart lib/secrets.dart   # e preencha (seção 7)
flutter pub get
flutter run                                    # celular/emulador conectado
flutter build apk --release                    # gera o APK Android
```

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

No aplicativo, o usuário inicial do campo "Usuário" é `rastreador` e o tópico inicial é `rastreador`. Host e senha vêm de `secrets.dart`. Todos os campos podem ser alterados na tela de configuração, mas **não ficam salvos** após fechar o aplicativo.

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
3. Abra o aplicativo e toque na engrenagem.
4. Confira endereço, usuário, senha e tópico; informe o **raio** em metros e o **telefone de notificação** com DDI.
5. Toque em **CONECTAR SISTEMA**. O estado muda para **ONLINE** e aparece "Inscrito no tópico: rastreador".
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

Comandos AT úteis para diagnóstico manual estão em `dispositivo/rastreador/readme.md`.

---

## 10. Limitações conhecidas

- **Alertas dependem do aplicativo aberto:** não há serviço em segundo plano nem notificação push; o WhatsApp é aberto com a mensagem pronta e o envio é confirmado pelo usuário.
- **Sem alerta por SMS** e **sem sensor de violação** dedicado: a violação é inferida pela ausência de dados (60 s).
- **Configuração não persistente:** os campos do aplicativo voltam aos valores iniciais ao reabrir.
- **Um dispositivo por vez:** o aplicativo acompanha um tópico; não há histórico de trajetos.
- **Alerta de ausência de dados x cadência do dispositivo:** o limite de 60 s do aplicativo é próximo do intervalo de publicação (~60 s + tempo de fix), o que pode gerar alertas falsos quando o fix demora.
- **Energia:** o firmware não mede a bateria nem usa modos de economia; o GNSS é religado a cada ciclo.
- **Saídas legadas:** os comandos `ligarMotor`/`ligarLed` (GPIO 17 e 33) são herança de um projeto anterior e não têm função no rastreador.
- **Identidade do aplicativo:** nome interno "Submarine Command" e pacote `com.example.app` ainda não foram personalizados.

---

## 11. Próximos passos

1. **Segunda etapa:** adaptar o dispositivo ao formato de brinco e implantá-lo no animal com o auxílio de pessoal técnico especializado.
2. Alerta por SMS e sensor dedicado de violação do dispositivo.
3. Leitura de bateria (`BOARD_BAT_ADC_PIN` na T-A7670) e modo de economia de energia, para testes de autonomia.
4. Invólucro impresso em 3D e replicação do protótipo nas placas T-A7670SA.
5. Aplicativo com vários animais, histórico de trajetos, configurações salvas e notificações em segundo plano.
6. Testes em campo com produtores da região.

---

## 12. Manutenção desta documentação

Este README e o [Manual do Usuário](MANUAL_DO_USUARIO.md) descrevem o código **exatamente como está publicado** neste repositório. Toda alteração no firmware (`dispositivo/`) ou no aplicativo (`aplicativo/`) deve ser acompanhada da atualização das seções correspondentes dos dois documentos – tópicos, formatos de mensagem, pinos, temporizações, telas, comportamento dos alertas e limitações.

---

**Projeto:** AgroLab CRIA – Laboratório Maker para Desenvolvimento de Tecnologias Inteligentes Aplicadas à Segurança no Agronegócio · FACEPE ARC-0632-1.03/26 · Edital FACEPE nº 19/2026 – Espaços CRIA
**Instituição:** Escola Técnica Estadual Aderico Alves de Vasconcelos (ETEAAV) – Goiana-PE
**Coordenação:** Prof. Danilo Monteiro Souza
