import 'package:bovitrace_alerts/bovitrace_alerts.dart';
import 'package:bovitrace_auth/bovitrace_auth.dart';
import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:bovitrace_map_kit/bovitrace_map_kit.dart';
import 'package:bovitrace_monitoring/bovitrace_monitoring.dart';
import 'package:bovitrace_settings/bovitrace_settings.dart';
import 'package:bovitrace_telemetry/bovitrace_telemetry.dart';

import '../secrets.dart'; // credenciais locais (ver secrets.example.dart)

/// Raiz de composição: o único lugar que conhece as implementações concretas.
///
/// Para trocar um serviço (mapa, transporte, canal de alerta, armazenamento),
/// altere apenas a linha correspondente aqui.
class AppDependencies {
  const AppDependencies({
    required this.logger,
    required this.initialSettings,
    required this.settingsRepository,
    required this.telemetryRepository,
    required this.mapRegistry,
    required this.sendTrackerAlert,
    required this.authRepository,
  });

  final Logger logger;
  final AppSettings initialSettings;
  final SettingsRepository settingsRepository;
  final TelemetryRepository telemetryRepository;
  final MapProviderRegistry mapRegistry;
  final SendTrackerAlert sendTrackerAlert;
  final AuthRepository authRepository;

  /// Tópico padrão publicado pelo firmware.
  static const String defaultTopic = 'rastreador';

  static Future<AppDependencies> create() async {
    const logger = ConsoleLogger();

    const defaults = AppSettings(
      brokerHost: kMqttHost,
      username: kMqttUser,
      password: kMqttPassword,
      topic: defaultTopic,
      radiusMeters: GeofenceMonitor.defaultRadiusMeters,
      alertPhone: '',
      mapProviderId: OpenStreetMapProvider.providerId,
    );
    final settingsRepository = SharedPreferencesSettingsRepository(defaults: defaults);

    // Serviços de mapa disponíveis. Para incluir outro (inclusive pago),
    // crie uma classe que estenda TileMapProvider/MapProvider e adicione-a aqui.
    final mapRegistry = MapProviderRegistry(
      providers: const [OpenStreetMapProvider()],
      defaultId: OpenStreetMapProvider.providerId,
    );

    return AppDependencies(
      logger: logger,
      initialSettings: await settingsRepository.load(),
      settingsRepository: settingsRepository,
      telemetryRepository: MqttTelemetryRepository(
        parser: CompositePositionParser.standard(),
        logger: logger,
      ),
      mapRegistry: mapRegistry,
      sendTrackerAlert: const SendTrackerAlert(channel: WhatsAppAlertChannel(), logger: logger),
      // Contas e sessão em SQLite no aparelho; senhas com PBKDF2-SHA256.
      authRepository: LocalAuthRepository(
        dataSource: SqfliteAuthDataSource(),
        hasher: const Pbkdf2PasswordHasher(),
        logger: logger,
      ),
    );
  }
}
