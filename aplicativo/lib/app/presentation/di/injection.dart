import 'package:app/app/core/constants/app_constants.dart';
import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/core/modules/page_module.dart';
import 'package:app/app/core/time/clock.dart';
import 'package:app/app/core/errors/result.dart';
import 'package:app/app/data/datasources/local/auth_local_datasource.dart';
import 'package:app/app/data/datasources/local/herd_local_datasource.dart';
import 'package:app/app/data/datasources/local/secret_store.dart';
import 'package:app/app/data/datasources/local/settings_local_datasource.dart';
import 'package:app/app/data/datasources/local/sqflite_auth_datasource.dart';
import 'package:app/app/data/repositories/cloud_herd_registry.dart';
import 'package:app/app/domain/entities/cloud_registry_config.dart';
import 'package:app/app/data/repositories/local_auth_repository.dart';
import 'package:app/app/data/repositories/mqtt_herd_registry.dart';
import 'package:app/app/data/repositories/mqtt_telemetry_repository.dart';
import 'package:app/app/data/repositories/prefs_settings_repository.dart';
import 'package:app/app/data/repositories/sqlite_herd_repository.dart';
import 'package:app/app/data/repositories/switchable_herd_registry.dart';
import 'package:app/app/data/services/pbkdf2_password_hasher.dart';
import 'package:app/app/data/services/alerts/callmebot_alert_service.dart';
import 'package:app/app/data/services/alerts/device_sms_alert_service.dart';
import 'package:app/app/data/services/alerts/sms_alert_service.dart';
import 'package:app/app/data/services/alerts/telegram_alert_service.dart';
import 'package:app/app/data/services/alerts/whatsapp_cloud_alert_service.dart';
import 'package:app/app/data/services/alerts/whatsapp_link_alert_service.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/repositories/auth_repository.dart';
import 'package:app/app/domain/repositories/herd_registry.dart';
import 'package:app/app/domain/repositories/herd_repository.dart';
import 'package:app/app/domain/repositories/password_hasher.dart';
import 'package:app/app/domain/repositories/settings_repository.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';
import 'package:app/app/domain/services/alert_service_registry.dart';
import 'package:app/app/domain/services/herd_monitor.dart';
import 'package:app/app/domain/services/position_parser.dart';
import 'package:app/app/domain/usecases/alerts/discover_alert_chat.dart';
import 'package:app/app/domain/usecases/alerts/notify_tracker_event.dart';
import 'package:app/app/domain/usecases/alerts/publish_device_config.dart';
import 'package:app/app/domain/usecases/alerts/send_test_alert.dart';
import 'package:app/app/domain/usecases/auth/login_user.dart';
import 'package:app/app/domain/usecases/auth/logout_user.dart';
import 'package:app/app/domain/usecases/auth/register_user.dart';
import 'package:app/app/domain/usecases/auth/restore_session.dart';
import 'package:app/app/domain/usecases/herd/manage_herd.dart';
import 'package:app/app/domain/usecases/herd/test_cloud_registry.dart';
import 'package:app/app/domain/usecases/settings/load_settings.dart';
import 'package:app/app/domain/usecases/settings/save_settings.dart';
import 'package:app/app/domain/usecases/telemetry/connect_to_broker.dart';
import 'package:app/app/domain/usecases/telemetry/disconnect_from_broker.dart';
import 'package:app/app/domain/usecases/telemetry/device_outputs.dart';
import 'package:app/app/domain/usecases/telemetry/send_device_command.dart';
import 'package:app/app/domain/usecases/telemetry/watch_telemetry.dart';
import 'package:app/app/presentation/navigation/app_navigator.dart';
import 'package:app/app/presentation/navigation/app_router.dart';
import 'package:app/app/presentation/pages/areas/areas_module.dart';
import 'package:app/app/presentation/pages/commands/commands_module.dart';
import 'package:app/app/presentation/pages/herd/herd_module.dart';
import 'package:app/app/presentation/pages/home/home_module.dart';
import 'package:app/app/presentation/pages/login/login_module.dart';
import 'package:app/app/presentation/pages/register/register_module.dart';
import 'package:app/app/presentation/pages/settings/settings_module.dart';
import 'package:app/app/presentation/pages/splash/splash_module.dart';
import 'package:app/app/presentation/pages/teams/teams_module.dart';
import 'package:app/app/presentation/services/access_sync.dart';
import 'package:app/app/presentation/services/alert_dispatcher.dart';
import 'package:app/app/presentation/services/auth_session.dart';
import 'package:app/app/presentation/services/device_config_sync.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:app/app/presentation/shared/map/map_provider_registry.dart';
import 'package:app/app/presentation/shared/map/open_street_map_provider.dart';
import 'package:app/secrets.dart';
import 'package:get_it/get_it.dart';

final GetIt getIt = GetIt.instance;

/// Screens of the app. To remove a screen, delete its folder in
/// `presentation/pages/` and its line here – nothing else breaks.
const List<PageModule> appModules = [
  SplashModule(),
  LoginModule(),
  RegisterModule(),
  HomeModule(),
  SettingsModule(),
  HerdModule(),
  CommandsModule(),
  TeamsModule(),
  AreasModule(),
];

/// Global dependency injection: core, data, domain and the app-wide services;
/// then every screen registers its own dependencies.
Future<void> configureDependencies({List<PageModule> modules = appModules}) async {
  const defaults = AppSettings(
    brokerHost: kMqttHost,
    username: kMqttUser,
    password: kMqttPassword,
    topic: AppConstants.defaultTopic,
    radiusMeters: AppConstants.defaultRadiusMeters,
    alertPhone: '',
    mapProviderId: OpenStreetMapProvider.providerId,
    alertServiceId: WhatsAppLinkAlertService.serviceId,
  );

  // ---------------------------------------------------------------- core
  getIt
    ..registerSingleton<Logger>(const ConsoleLogger())
    ..registerSingleton<Clock>(const SystemClock());

  // ---------------------------------------------------------------- data
  getIt
    ..registerLazySingleton<AuthLocalDataSource>(SqfliteAuthDataSource.new)
    ..registerLazySingleton<PasswordHasher>(() => const Pbkdf2PasswordHasher())
    ..registerLazySingleton<AuthRepository>(
        () => LocalAuthRepository(dataSource: getIt(), hasher: getIt(), logger: getIt(), clock: getIt()))
    ..registerLazySingleton(SettingsLocalDataSource.new)
    ..registerLazySingleton<SecretStore>(SecureSecretStore.new)
    ..registerLazySingleton<SettingsRepository>(
        () => PrefsSettingsRepository(defaults: defaults, dataSource: getIt(), secrets: getIt()))
    ..registerLazySingleton<PositionParser>(CompositePositionParser.standard)
    ..registerLazySingleton<TelemetryRepository>(
        () => MqttTelemetryRepository(parser: getIt(), logger: getIt(), clock: getIt()))
    // A second, independent connection (checks a new server before switching).
    ..registerSingleton<TelemetryRepositoryFactory>(
        () => MqttTelemetryRepository(parser: getIt(), logger: getIt(), clock: getIt()))
    ..registerLazySingleton<HerdLocalDataSource>(SqfliteHerdDataSource.new)
    ..registerLazySingleton<HerdRepository>(() => SqliteHerdRepository(getIt()))
    // Shared register: the MQTT broker (default) or a cloud server, chosen in Ajustes.
    ..registerLazySingleton(() => CloudHerdRegistry(
          config: () => CloudRegistryConfig(
            baseUrl: getIt<SettingsStore>().state.cloudUrl,
            token: getIt<SettingsStore>().state.cloudToken,
            provider: getIt<SettingsStore>().state.cloudProvider,
          ),
          logger: getIt(),
        ))
    ..registerLazySingleton<CloudRegistryChecker>(() => getIt<CloudHerdRegistry>())
    ..registerSingleton<HerdRegistryOnBroker>((telemetry, root) => MqttHerdRegistry(telemetry: telemetry, root: () => root))
    ..registerLazySingleton<HerdRegistry>(() => SwitchableHerdRegistry(
          mqtt: MqttHerdRegistry(telemetry: getIt(), root: () => getIt<SettingsStore>().state.topic),
          cloud: getIt(),
          useCloud: () => getIt<SettingsStore>().state.dataSource == DataSource.cloud,
        ))
    // Available alert services. To add one, implement AlertService in
    // data/services/alerts/ and list it here.
    ..registerLazySingleton(() => AlertServiceRegistry(
          services: [
            const WhatsAppLinkAlertService(),
            CallMeBotAlertService(),
            WhatsAppCloudAlertService(
              config: const WhatsAppCloudConfig(
                accessToken: kWhatsAppCloudToken,
                phoneNumberId: kWhatsAppCloudPhoneNumberId,
                templateName: kWhatsAppCloudTemplate,
                languageCode: kWhatsAppCloudLanguage,
              ),
            ),
            TelegramAlertService(botToken: kTelegramBotToken),
            const SmsAlertService(),
            DeviceSmsAlertService(requestTest: _requestDeviceTestSms),
          ],
          defaultId: WhatsAppLinkAlertService.serviceId,
        ));

  // ---------------------------------------------------------------- domain
  getIt
    ..registerLazySingleton(HerdMonitor.new)
    ..registerFactory(() => LoginUser(getIt()))
    ..registerFactory(() => RegisterUser(getIt()))
    ..registerFactory(() => LogoutUser(getIt()))
    ..registerFactory(() => RestoreSession(getIt()))
    ..registerFactory(() => LoadSettings(getIt()))
    ..registerFactory(() => SaveSettings(getIt()))
    ..registerFactory(() => ConnectToBroker(getIt()))
    ..registerFactory(() => DisconnectFromBroker(getIt()))
    ..registerFactory(() => WatchTelemetry(getIt()))
    ..registerFactory(() => SendDeviceCommand(getIt()))
    ..registerFactory(() => LoadHerd(getIt()))
    ..registerFactory(() => SaveTracker(getIt()))
    ..registerFactory(() => RemoveTracker(getIt()))
    ..registerFactory(() => SaveArea(getIt()))
    ..registerFactory(() => RemoveArea(getIt()))
    ..registerFactory(() => SaveTeam(getIt()))
    ..registerFactory(() => RemoveTeam(getIt()))
    ..registerFactory(() => PublishOutputs(getIt()))
    ..registerFactory(() => PublishSetup(getIt()))
    ..registerFactory(() => FollowDevices(getIt()))
    ..registerFactory(() => NotifyTrackerEvent(registry: getIt(), logger: getIt()))
    ..registerFactory(() => SendTestAlert(registry: getIt(), logger: getIt()))
    ..registerFactory(() => DiscoverAlertChat(getIt()))
    ..registerFactory(() => PublishDeviceConfig(getIt()))
    ..registerFactory(() => TestCloudRegistry(getIt()));

  // ---------------------------------------------------------------- app-wide services
  final settings = SettingsStore(initial: defaults, loadSettings: getIt(), saveSettings: getIt());
  await settings.load();
  getIt
    ..registerSingleton(settings)
    ..registerSingleton(AuthSession(
      restoreSession: getIt(),
      loginUser: getIt(),
      registerUser: getIt(),
      logoutUser: getIt(),
    ))
    ..registerSingleton(TelemetrySession(
      connectToBroker: getIt(),
      disconnectFromBroker: getIt(),
      watchTelemetry: getIt(),
    ));
  final herd = HerdSession(
    watchTelemetry: getIt(),
    telemetry: getIt(),
    loadHerd: getIt(),
    saveTracker: getIt(),
    removeTracker: getIt(),
    saveArea: getIt(),
    removeArea: getIt(),
    saveTeam: getIt(),
    removeTeam: getIt(),
    sendCommand: getIt(),
    publishOutputs: getIt(),
    publishSetup: getIt(),
    followDevices: getIt(),
    registry: getIt(),
    settings: getIt(),
    monitor: getIt(),
    clock: getIt(),
  );
  await herd.load();
  getIt
    ..registerSingleton(herd)
    ..registerSingleton(AlertDispatcher(herd: getIt(), settings: getIt(), notifyTrackerEvent: getIt()))
    ..registerSingleton(AccessSync(auth: getIt(), herd: getIt(), settings: getIt(), logger: getIt()))
    ..registerSingleton(DeviceConfigSync(
      settings: getIt(),
      telemetry: getIt(),
      herd: getIt(),
      registry: getIt(),
      publishDeviceConfig: getIt(),
      logger: getIt(),
    ))
    // Available map services. To add one (even a paid service), extend
    // TileMapProvider/MapProvider and list it here.
    ..registerSingleton(MapProviderRegistry(
      providers: const [OpenStreetMapProvider()],
      defaultId: OpenStreetMapProvider.providerId,
    ));

  // ---------------------------------------------------------------- screens
  for (final module in modules) {
    module.register(getIt);
  }
  final navigator = AppNavigator(modules.map((m) => m.name));
  getIt
    ..registerSingleton(navigator)
    ..registerSingleton(AppRouter(modules: modules, auth: getIt(), navigator: navigator));
}

/// "Enviar teste" of the "SMS pelo rastreador" service: asks the first
/// connected animal's board to send a test SMS.
Future<Result<void>> _requestDeviceTestSms() async {
  final herd = getIt<HerdSession>().state;
  for (final t in herd.trackers) {
    if (t.health != TrackerHealth.silent && t.live.online == true) {
      return getIt<HerdSession>().sendCommand(t.id, 'testeSms');
    }
  }
  return const Failure('nenhuma placa do rebanho está conectada agora');
}
