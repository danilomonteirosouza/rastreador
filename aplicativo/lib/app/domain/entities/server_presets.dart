/// Ready-made settings of the main MQTT providers and cloud registers: the
/// person picks one, fills in what the provider's console shows, and the app
/// and the boards keep working (see the server switch in Ajustes → Servidor).
library;

/// An MQTT provider the boards work with (username/password over TLS, free topics).
class BrokerPreset {
  const BrokerPreset({
    required this.id,
    required this.name,
    required this.hostHint,
    required this.help,
    this.port = 8883,
    this.tls = true,
    this.allowTlsOff = false,
    this.allowCa = false,
  });

  final String id;
  final String name;
  final String hostHint;

  /// Where to find each value in the provider's console.
  final String help;
  final int port;
  final bool tls;

  /// Plain TCP allowed (private network broker only).
  final bool allowTlsOff;

  /// The broker may use its own certificate authority (paste the PEM).
  final bool allowCa;

  static const hivemq = BrokerPreset(
    id: 'hivemq',
    name: 'HiveMQ Cloud',
    hostHint: 'xxxxxxxx.s1.eu.hivemq.cloud',
    help: 'Console HiveMQ Cloud › seu cluster › Overview: "Cluster URL" (porta TLS 8883). '
        'Access Management: crie um usuário e senha com permissão de publicar e assinar.',
  );

  static const emqx = BrokerPreset(
    id: 'emqx',
    name: 'EMQX Cloud',
    hostHint: 'xxxxxxxx.ala.us-east-1.emqxsl.com',
    help: 'Console EMQX Cloud › implantação › Overview: endereço (porta MQTT over TLS 8883). '
        'Access Control › Authentication: adicione usuário e senha (não aceita conexão anônima).',
  );

  static const ownServer = BrokerPreset(
    id: 'own',
    name: 'Mosquitto / servidor próprio',
    hostHint: 'mqtt.seudominio.com.br',
    help: 'Servidor com TLS na porta 8883 e usuário/senha (password_file). Com certificado Let\'s Encrypt '
        'nada mais é preciso; com autoridade própria, cole o certificado raiz (PEM).',
    allowCa: true,
  );

  static const custom = BrokerPreset(
    id: 'custom',
    name: 'Outro broker MQTT',
    hostHint: 'endereço do broker',
    help: 'Qualquer broker MQTT 3.1.1 com usuário e senha e tópicos livres. TLS recomendado; sem TLS só em rede '
        'privada. Provedores que exigem certificado por dispositivo (AWS IoT, Azure) não são compatíveis.',
    allowTlsOff: true,
    allowCa: true,
  );

  static const all = [hivemq, emqx, ownServer, custom];

  static BrokerPreset byId(String id) => all.firstWhere((p) => p.id == id, orElse: () => custom);
}

/// Where the shared register (animals, areas, teams, users) can live in the cloud.
enum CloudProvider {
  /// The app's own REST contract (see CloudHerdRegistry).
  api('API própria', 'https://api.seudominio.com.br/bovitrace', 'Chave de acesso (Bearer)',
      'Servidor que implementa GET /herd, PUT e DELETE /{tipo}/{id} com "Authorization: Bearer <chave>".'),

  /// Firebase Realtime Database (REST, `.json` paths).
  firebase('Firebase Realtime Database', 'https://<projeto>-default-rtdb.firebaseio.com', 'Segredo do banco ou token',
      'Console Firebase › Realtime Database: copie a URL. A chave é o segredo do banco (Configurações do projeto › '
          'Contas de serviço › Chaves secretas do banco) ou um token de acesso. Os dados ficam em /bovitrace.'),

  /// Supabase (PostgREST): one table `bovitrace_registro`.
  supabase('Supabase', 'https://<projeto>.supabase.co', 'Chave da API (service_role)',
      'Supabase › Project Settings › API: URL e chave. Crie a tabela no SQL Editor:\n'
          'create table bovitrace_registro (kind text, id text, data jsonb not null, primary key (kind, id));');

  const CloudProvider(this.label, this.urlHint, this.keyLabel, this.help);

  final String label;
  final String urlHint;
  final String keyLabel;
  final String help;
}
