# Manual do Usuário – BoviTrace

Este manual ensina a **montar**, **configurar**, **usar**, **cuidar** e **replicar** o BoviTrace – rastreador de bovinos desenvolvido no AgroLab CRIA da ETE Aderico Alves de Vasconcelos (Goiana-PE), projeto FACEPE ARC-0632-1.03/26.

Para detalhes de funcionamento interno (arquitetura, protocolo, temporizações), consulte o [README técnico](README.md).

> **Nesta versão**, o BoviTrace é um **protótipo validado em laboratório**: dispositivo eletrônico, firmware, servidor MQTT e aplicativo. A adaptação ao formato de **brinco** e a implantação no animal serão feitas em uma segunda etapa, **com o auxílio de pessoal técnico especializado**. Não fixe o protótipo atual em animais.

---

## Sumário

1. [O que é o BoviTrace](#1-o-que-é-o-bovitrace)
2. [Lista de materiais](#2-lista-de-materiais)
3. [Preparando o computador](#3-preparando-o-computador)
4. [Montando e gravando o dispositivo](#4-montando-e-gravando-o-dispositivo)
5. [Preparando o servidor (HiveMQ Cloud)](#5-preparando-o-servidor-hivemq-cloud)
6. [Instalando o aplicativo](#6-instalando-o-aplicativo)
7. [Uso no dia a dia](#7-uso-no-dia-a-dia)
8. [Cuidados com o equipamento](#8-cuidados-com-o-equipamento)
9. [Replicando o BoviTrace](#9-replicando-o-bovitrace)
10. [Problemas comuns](#10-problemas-comuns)
11. [Perguntas frequentes](#11-perguntas-frequentes)

---

## 1. O que é o BoviTrace

O BoviTrace informa, pelo celular, **onde está o animal** e **avisa pelo WhatsApp** quando:

- o animal **sai da área definida** (cerca virtual com raio em metros);
- o dispositivo **para de transmitir** por mais de 60 segundos (desligado, sem sinal, danificado ou violado).

Como funciona:

```
[Dispositivo com GPS e 4G] --internet--> [Servidor MQTT na nuvem] --internet--> [Aplicativo no celular] --> [WhatsApp]
```

O dispositivo envia a posição cerca de **uma vez por minuto**. Ele usa a rede **4G** de Vivo, TIM ou Claro e, se o 4G não estiver disponível, um **Wi-Fi** previamente configurado.

---

## 2. Lista de materiais

### 2.1 Para cada dispositivo

| Item | Quantidade | Referência de preço* |
|---|---|---|
| Placa LilyGO com ESP32 + modem 4G (A7670) + GNSS – **T-Call A7670E** (usada no protótipo) ou **T-A7670SA R2** | 1 | R$ 499,00 (T-A7670SA R2) |
| Bateria 18650 (Li-ion, 3,7 V) | 1 | R$ 112,00 (3000 mAh) |
| Antenas LTE e GNSS compatíveis com a placa (normalmente acompanham a placa) | 1 de cada | – |
| Chip (SIM) de operadora com **plano de dados**, **sem PIN** | 1 | conforme plano |
| Cabo USB de dados compatível com a placa | 1 | – |
| Filamento PLA para o invólucro impresso em 3D (opcional nesta etapa) | ~100 g | ~R$ 105,00/kg |

\* Valores das notas fiscais do projeto (outubro/2026), sem frete. Custo aproximado por unidade, sem plano de dados: **cerca de R$ 610**.

### 2.2 Bancada (uma vez por laboratório)

- computador com Windows, Linux ou macOS e acesso à internet;
- multímetro;
- estação de solda, suporte com lupa e acessórios (para manutenção e montagem de invólucros);
- carregador de baterias 18650;
- celular Android (ou iPhone, com computador macOS para compilar) com WhatsApp instalado.

---

## 3. Preparando o computador

### 3.1 Para o dispositivo (Arduino IDE)

1. Instale a **Arduino IDE 2.x**.
2. Em **Arquivo → Preferências → URLs adicionais de gerenciadores de placas**, adicione:
   `https://espressif.github.io/arduino-esp32/package_esp32_index.json`
3. Em **Ferramentas → Placa → Gerenciador de placas**, instale **esp32 (Espressif Systems)**.
4. Instale as bibliotecas usadas pelo firmware:
   - **TinyGSM com suporte ao A7670** e **StreamDebugger**: use as versões que acompanham os exemplos oficiais da LilyGO (repositório `LilyGO-T-A76XX`, pasta `lib`), copiando-as para a pasta `libraries` do Arduino;
   - **PubSubClient** (de Nick O'Leary), pelo Gerenciador de Bibliotecas.
5. Se a placa não aparecer como porta serial ao conectar o cabo USB, instale o driver do conversor USB-serial da placa (CH340 ou CH9102).

### 3.2 Para o aplicativo (Flutter)

1. Instale o **Flutter** (canal *stable*, versão 3.47 ou superior), o **Android Studio** (com Android SDK) e o **Java 17**. O projeto usa Gradle 9.3.1, Android Gradle Plugin 9.1.0 e Kotlin 2.4.0 (baixados automaticamente no primeiro build).
2. Rode `flutter doctor` no terminal e resolva os itens apontados.
3. Para gerar a versão de iPhone, é necessário um computador macOS com Xcode.

---

## 4. Montando e gravando o dispositivo

### 4.1 Montagem

1. **Com a placa desligada**, conecte as antenas LTE e GNSS nos conectores indicados na serigrafia da placa.
2. Insira o **chip** no slot, na posição indicada na placa.
3. Encaixe a **bateria 18650** no suporte, respeitando a **polaridade** (+ e −) marcada na placa.

> Nunca ligue o modem 4G sem a antena LTE conectada.

### 4.2 Credenciais

1. Baixe o código: `git clone https://github.com/danilomonteirosouza/rastreador.git`
2. Na pasta `dispositivo/rastreador`, copie `secrets.example.h` para **`secrets.h`**.
3. Edite `secrets.h` e preencha:
   - `WIFI_SSID` e `WIFI_PASSWORD` – rede Wi-Fi de contingência;
   - `MQTT_SERVER`, `MQTT_USER` e `MQTT_PASSWORD` – dados do HiveMQ Cloud (seção 5).

O arquivo `secrets.h` não é enviado ao GitHub. Nunca publique senhas no repositório.

### 4.3 Seleção da placa

Abra `dispositivo/rastreador/utilities.h` e deixe **apenas uma** placa sem comentário (`//`):

| Placa | Linha que deve ficar ativa |
|---|---|
| T-Call A7670E (versão V1.0 – confira na serigrafia) | `#define LILYGO_T_CALL_A7670_V1_0` |
| T-Call A7670 (versão V1.1) | `#define LILYGO_T_CALL_A7670_V1_1` |
| T-A7670E / T-A7670SA / T-A7670G (R2) | `#define LILYGO_T_A7670` |

> Na **T-A7670**, o GPIO 33 é usado pelo modem. Antes de gravar nessa placa, altere a saída `kLedPin` (GPIO 33) em `src/config/app_config.h`. Veja o README, seção 5.1.

### 4.4 Gravação

1. Abra `dispositivo/rastreador/rastreador.ino` na Arduino IDE.
2. Em **Ferramentas**, escolha a placa **ESP32 Dev Module** e a **porta** serial da placa. A pasta `src/` (as demais partes do firmware) é compilada junto automaticamente.
3. Clique em **Carregar** (seta para a direita) e aguarde "Carregamento concluído".
4. Abra o **Monitor Serial** em **115200** e acompanhe o boot. O esperado é:
   - `Modem respondeu em 115200` e `SIM card pronto`;
   - `Conexão 4G ativa em <OPERADORA>` (ou `Wi-Fi conectado`);
   - `MQTT(S) conectado ao HiveMQ Cloud` (ou `MQTT Wi-Fi conectado com sucesso`);
   - depois de alguns minutos, ao ar livre: `GPS com coordenadas válidas` e `Mensagem publicada`.

---

## 5. Preparando o servidor (HiveMQ Cloud)

1. Crie uma conta no **HiveMQ Cloud** e um *cluster* (o plano gratuito atende ao protótipo).
2. Anote o **endereço do cluster** (termina em `.hivemq.cloud`). A porta é **8883**.
3. Em **Access Management**, crie um usuário e senha com permissão de **publicar e assinar**.
4. Use esses dados no `secrets.h` (dispositivo) e no `secrets.dart` ou na tela de configuração (aplicativo).
5. Para testar, use o **Web Client** do próprio HiveMQ: assine `rastreador` e veja as posições chegando.

---

## 6. Instalando o aplicativo

1. Na pasta `aplicativo/lib`, copie `secrets.example.dart` para **`secrets.dart`** e preencha endereço, usuário e senha do HiveMQ.
2. No terminal, dentro da pasta `aplicativo`:
   ```bash
   flutter pub get
   flutter build apk --release
   ```
3. O instalador fica em `aplicativo/build/app/outputs/flutter-apk/app-release.apk`.
4. Copie o APK para o celular Android e instale. Será necessário permitir "instalar apps de fontes desconhecidas". O aplicativo aparece como **BoviTrace**.
5. Para testar com o celular conectado ao computador por USB, use `flutter run`.
6. (Opcional) Rode os testes automáticos de cada módulo, por exemplo `cd packages/monitoring` e `flutter test` (veja o README, seção 6.9).

---

## 7. Uso no dia a dia

### 7.1 Entrar e conectar

1. Ligue o dispositivo em **área aberta** (o GPS precisa de céu visível). A primeira posição pode levar alguns minutos.
2. Abra o **BoviTrace**. Depois da abertura animada:
   - **primeira vez:** toque em **Criar conta**, preencha nome, e-mail e senha (8 caracteres ou mais, com letras e números) e confirme. Uma animação confirma a criação;
   - **próximas vezes:** a conta fica lembrada e o aplicativo abre direto no mapa. Se você saiu da conta, entre com e-mail e senha.
3. Toque no ícone de **configurações** (canto superior direito) e confira, em **Conexão**, o **endereço do broker**, o **usuário**, a **senha** e o **tópico** (`rastreador`).
4. Em **Cerca virtual**, ajuste o **raio** no controle deslizante (50 m a 5 km). Em **Alertas**, informe o **telefone** que receberá o alerta, só com números (ex.: `5581999999999`). Em **Mapa**, escolha o serviço (padrão: OpenStreetMap). Esses valores são salvos na hora.
5. Toque em **CONECTAR**. O botão mostra o carregamento e fica bloqueado até terminar; o estado muda para **ONLINE** (ponto verde pulsando). Enquanto estiver conectado, só é possível **DESCONECTAR**: para trocar os dados do broker, desconecte antes.

> Também é possível conectar pelo botão **Conectar** do cartão "Sem conexão", no painel da tela inicial.

### 7.2 Definir a área (cerca virtual)

- A **primeira posição recebida** vira o centro da área automaticamente (marcador amarelo e círculo no mapa).
- Para mudar o centro: leve o dispositivo ao ponto desejado, espere a posição atualizar e toque no botão da **bandeira** (sobre o mapa) ou em **Usar posição atual como centro** (Configurações → Cerca virtual).
- Para mudar o tamanho: ajuste o **Raio** em Configurações → Cerca virtual (vale na hora, sem reconectar).

### 7.3 Acompanhar

| Na tela | Significado |
|---|---|
| **ONLINE / CONECTANDO / OFFLINE** (barra superior) | conexão do aplicativo com o servidor |
| Ponto com ondas no mapa | posição atual do dispositivo; fica **vermelho** quando sai da área |
| Círculo e marcador violeta | limite e centro da área; a borda fica vermelha com o animal fora |
| Botão da **mira** | centraliza o mapa no dispositivo |
| Botão da **bandeira** | usa a posição atual como centro da área |
| Painel inferior (arraste para cima) | "Atualizado há…", latitude e longitude, situação da cerca (dentro/fora, distância e raio) e o último dado recebido |
| Ícone (i) no canto do mapa | créditos do serviço de mapa (ex.: © OpenStreetMap contributors) |

### 7.4 Alertas

- **Saída da área:** o WhatsApp abre com a mensagem "ALERTA: ... saiu da área de atuação", com a posição e a distância. Toque em **Enviar**.
- **Sem dados por 60 s:** o WhatsApp abre com "ALERTA: ... está desconectado" e a última posição conhecida.
- No próprio aplicativo, um **aviso animado** aparece no topo (com vibração) e some em alguns segundos; quando o animal volta, aparece "De volta à área".
- Cada alerta é enviado **uma vez**. O de área é rearmado quando o animal volta; o de desconexão, quando chega nova posição.

> **Importante:** os alertas só são gerados com o **aplicativo aberto** e conectado. Mantenha a tela do aplicativo ativa durante o monitoramento.

### 7.5 Desligar

1. No aplicativo, Configurações → **DESCONECTAR**. Para trocar de usuário, use **Sair da conta** (seção Conta).
2. Desligue o dispositivo (ou retire a bateria) e guarde-o em local seco.

### 7.6 Observações

- As configurações (endereço, usuário, tópico, raio, telefone e mapa) **ficam salvas no celular**. A **senha do broker não é salva**: ela vem do `secrets.dart` usado para gerar o aplicativo.
- A **conta do aplicativo** (login) fica só neste celular e não tem recuperação de senha. Guarde a senha.

---

## 8. Cuidados com o equipamento

### 8.1 Bateria 18650

- Use apenas o **carregador apropriado** e não deixe carregando sem supervisão.
- Não use baterias amassadas, estufadas, molhadas ou aquecidas; descarte-as em ponto de coleta adequado.
- Respeite a polaridade ao encaixar.

### 8.2 Placa e antenas

- Manuseie a placa pelas bordas e evite tocar nos componentes com a placa ligada.
- Não ligue o modem sem a antena LTE.
- Proteja contra água, poeira e quedas. O protótipo **não é à prova d'água**.
- Para soldar ou medir, desligue a alimentação e retire a bateria.

### 8.3 Chip e plano de dados

- Use chip **sem PIN** e com plano de dados ativo. O dispositivo envia pouco tráfego, mas fica conectado continuamente.
- Ao trocar de operadora, confira se ela está na lista do firmware (Vivo, TIM, Claro). Para outra operadora, inclua a APN na tabela `kApns[]` em `dispositivo/rastreador/src/config/app_config.h`.

### 8.4 Senhas

- Mantenha `secrets.h` e `secrets.dart` apenas no seu computador.
- Se uma senha for exposta, troque-a imediatamente no HiveMQ Cloud ou no roteador Wi-Fi e atualize os arquivos.

---

## 9. Replicando o BoviTrace

Para montar novas unidades ou levar o projeto a outra escola:

1. **Materiais:** providencie os itens da seção 2.1 para cada dispositivo.
2. **Código:** clone o repositório (seção 4.2). Não é preciso alterar o código para replicar, apenas as credenciais e a seleção da placa.
3. **Servidor:** use o mesmo cluster HiveMQ ou crie um por escola (seção 5).
4. **Vários dispositivos ao mesmo tempo:**
   - cada placa já se identifica no servidor por um código único (`ESP32-A7670E-<MAC>`);
   - porém **todas publicam no mesmo tópico `rastreador`**, e o aplicativo acompanha **um tópico por vez**. Para acompanhar animais separadamente, mude o nome do tópico no firmware (`kTopicPosition` e `kTopicCommands`, em `src/config/app_config.h`) – por exemplo `rastreador/animal01` – e informe o mesmo nome no campo **Tópico de Escuta** do aplicativo.
5. **Grave** cada placa (seção 4.4) e **teste** com o monitor serial e o aplicativo antes de usar.
6. **Registre** cada unidade (número da placa, chip, tópico) em uma planilha da bancada.
7. **Invólucro:** o filamento PLA do laboratório pode ser usado para imprimir caixas de proteção. Mantenha as antenas livres de metal.
8. **Brinco e uso no animal:** previstos para a segunda etapa, com acompanhamento de pessoal técnico especializado.

### Atividades sugeridas para novas turmas

| Nível | Atividade |
|---|---|
| Iniciante | gravar o firmware, ler o monitor serial e acompanhar as etapas de conexão |
| Intermediário | publicar posições de teste pelo Web Client do HiveMQ e observar o aplicativo e os alertas |
| Avançado | criar um tópico por animal; adicionar um novo serviço de mapa (`MapProvider`) ou canal de alerta (`AlertChannel`); adicionar leitura de bateria |
| Projeto | alerta por SMS, sensor de violação, histórico de trajetos, invólucro em 3D |

---

## 10. Problemas comuns

| Problema | O que fazer |
|---|---|
| A placa não aparece no computador | troque o cabo USB (precisa ser de dados) e instale o driver CH340/CH9102 |
| Erro de compilação `secrets.h: No such file` | crie o `secrets.h` a partir do `secrets.example.h` (seção 4.2) |
| Monitor serial mostra `Falha no AutoBaud` | confira a placa selecionada em `utilities.h` e a bateria/alimentação |
| `SIM não disponível no boot` | reencaixe o chip; desative o PIN usando um celular |
| Fica tentando registrar na rede | sem cobertura; confira a antena LTE ou use o Wi-Fi de contingência |
| Conecta mas não aparece posição | GPS sem céu visível; leve para área aberta e aguarde |
| Aplicativo em **OFFLINE** | confira endereço, usuário e senha do HiveMQ e a internet do celular |
| Posições não chegam ao aplicativo | o "Tópico de Escuta" deve ser igual ao do dispositivo (`rastreador`) |
| O WhatsApp não abre no alerta | preencha o telefone com DDI e DDD, só números |
| O mapa escolhido não aparece | o serviço exige chave; sem ela, o aplicativo usa o OpenStreetMap |
| O botão **CONECTAR** não responde | o aplicativo já está conectando ou conectado; para mudar o broker, toque em **DESCONECTAR** antes |
| Esqueci a senha da conta | limpe os dados do aplicativo nas configurações do Android e crie uma nova conta |
| Alerta de "desconectado" sem motivo aparente | o GPS demorou a obter posição naquele ciclo; observe se a posição volta no ciclo seguinte |

Mais detalhes no [README técnico](README.md), seção 9.

---

## 11. Perguntas frequentes

**Funciona sem internet no celular?**
Não. O aplicativo recebe as posições pelo servidor na nuvem.

**Funciona onde não há sinal de celular?**
Só se houver o Wi-Fi configurado ao alcance. Sem 4G e sem Wi-Fi, o dispositivo não transmite e o aplicativo emite o alerta de desconexão.

**De quanto em quanto tempo a posição é atualizada?**
Cerca de uma vez por minuto; pode demorar mais quando o GPS leva tempo para obter a posição.

**Quanto dura a bateria?**
Ainda não foi medido. Os testes de autonomia estão entre os próximos passos.

**Posso fixar o dispositivo no animal?**
Não nesta etapa. A adaptação ao formato de brinco e a implantação serão feitas na segunda etapa, com pessoal técnico especializado.

**Onde está o código?**
`https://github.com/danilomonteirosouza/rastreador` – firmware em `dispositivo/`, aplicativo em `aplicativo/`.

---

**AgroLab CRIA – ETE Aderico Alves de Vasconcelos (Goiana-PE)** · Projeto FACEPE ARC-0632-1.03/26 · Coordenação: Prof. Danilo Monteiro Souza
