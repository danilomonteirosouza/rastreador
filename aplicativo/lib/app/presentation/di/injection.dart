import 'package:app/app/core/constants/app_constants.dart';
import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/core/modules/page_module.dart';
import 'package:app/app/core/time/clock.dart';
import 'package:app/app/data/datasources/local/auth_local_datasource.dart';
import 'package:app/app/data/datasources/local/settings_local_datasource.dart';
import 'package:app/app/data/datasources/local/sqflite_auth_datasource.dart';
import 'package:app/app/data/repositories/local_auth_repository.dart';
import 'package:app/app/data/repositories/mqtt_telemetry_repository.dart';
import 'package:app/app/data/repositories/prefs_settings_repository.dart';
import 'package:app/app/data/services/pbkdf2_password_hasher.dart';
import 'package:app/app/data/services/alerts/callmebot_alert_service.dart';
import 'package:app/app/data/services/alerts/device_sms_alert_service.dart';
import 'package:app/app/data/services/alerts/sms_alert_service.dart';
import 'package:app/app/data/services/alerts/telegram_alert_service.dart';
import 'package:app/app/data/services/alerts/whatsapp_cloud_alert_service.dart';
import 'package:app/app/data/services/alerts/whatsapp_link_alert_service.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/repositories/auth_repository.dart';
import 'package:app/app/domain/repositories/password_hasher.dart';
import 'package:app/app/domain/repositories/settings_repository.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';
import 'package:app/app/domain/services/alert_service_registry.dart';
import 'package:app/app/domain/services/geofence_monitor.dart';
import 'package:app/app/domain/services/offline_watchdog.dart';
import 'package:app/app/domain/services/position_parser.dart';
import 'package:app/app/domain/usecases/alerts/discover_alert_chat.dart';
import 'package:app/app/domain/usecases/alerts/notify_tracker_event.dart';
import 'package:app/app/domain/usecases/alerts/publish_device_config.dart';
import 'package:app/app/domain/usecases/alerts/send_test_alert.dart';
import 'package:app/app/domain/usecases/auth/login_user.dart';
import 'package:app/app/domain/usecases/auth/logout_user.dart';
import 'package:app/app/domain/usecases/auth/register_user.dart';
import 'package:app/app/domain/usecases/auth/restore_session.dart';
import 'package:app/app/domain/usecases/monitoring/check_tracker_silence.dart';
import 'package:app/app/domain/usecases/monitoring/configure_geofence.dart';
import 'package:app/app/domain/usecases/monitoring/evaluate_position.dart';
import 'package:app/app/domain/usecases/monitoring/recenter_geofence.dart';
import 'package:app/app/domain/usecases/settings/load_settings.dart';
import 'package:app/app/domain/usecases/settings/save_settings.dart';
import 'package:app/app/domain/usecases/telemetry/connect_to_broker.dart';
import 'package:app/app/domain/usecases/telemetry/disconnect_from_broker.dart';
import 'package:app/app/domain/usecases/telemetry/watch_telemetry.dart';
import 'package:app/app/presentation/navigation/app_navigator.dart';
import 'package:app/app/presentation/navigation/app_router.dart';
import 'package:app/app/presentation/pages/home/home_module.dart';
import 'package:app/app/presentation/pages/login/login_module.dart';
import 'package:app/app/presentation/pages/register/register_module.dart';
import 'package:app/app/presentation/pages/settings/settings_module.dart';
import 'package:app/app/presentation/pages/splash/splash_module.dart';
import 'package:app/app/presentation/services/alert_dispatcher.dart';
import 'package:app/app/presentation/services/auth_session.dart';
import 'package:app/app/presentation/services/device_config_sync.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:app/app/presentation/services/tracker_monitor.dart';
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
    ..registerLazySingleton<SettingsRepository>(() => PrefsSettingsRepository(defaults: defaults, dataSource: getIt()))
    ..registerLazySingleton<PositionParser>(CompositePositionParser.standard)
    ..registerLazySingleton<TelemetryRepository>(
        () => MqttTelemetryRepository(parser: getIt(), logger: getIt(), clock: getIt()))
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
            DeviceSmsAlertService(repository: getIt(), baseTopic: () => getIt<SettingsStore>().state.topic),
          ],
          defaultId: WhatsAppLinkAlertService.serviceId,
        ));

  // ---------------------------------------------------------------- domain
  getIt
    ..registerLazySingleton(GeofenceMonitor.new)
    ..registerLazySingleton(OfflineWatchdog.new)
    ..registerFactory(() => LoginUser(getIt()))
    ..registerFactory(() => RegisterUser(getIt()))
    ..registerFactory(() => LogoutUser(getIt()))
    ..registerFactory(() => RestoreSession(getIt()))
    ..registerFactory(() => LoadSettings(getIt()))
    ..registerFactory(() => SaveSettings(getIt()))
    ..registerFactory(() => ConnectToBroker(getIt()))
    ..registerFactory(() => DisconnectFromBroker(getIt()))
    ..registerFactory(() => WatchTelemetry(getIt()))
    ..registerFactory(() => EvaluatePosition(getIt(), getIt()))
    ..registerFactory(() => CheckTrackerSilence(getIt(), getIt()))
    ..registerFactory(() => RecenterGeofence(getIt()))
    ..registerFactory(() => SetGeofenceRadius(getIt()))
    ..registerFactory(() => ResetMonitoringAlerts(getIt(), getIt()))
    ..registerFactory(() => NotifyTrackerEvent(registry: getIt(), logger: getIt()))
    ..registerFactory(() => SendTestAlert(registry: getIt(), logger: getIt()))
    ..registerFactory(() => DiscoverAlertChat(getIt()))
    ..registerFactory(() => PublishDeviceConfig(getIt()));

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
  getIt.registerSingleton(TrackerMonitor(
    telemetry: getIt(),
    settings: getIt(),
    geofence: getIt(),
    evaluatePosition: getIt(),
    checkTrackerSilence: getIt(),
    recenterGeofence: getIt(),
    setGeofenceRadius: getIt(),
    resetAlerts: getIt(),
  ));
  getIt
    ..registerSingleton(AlertDispatcher(monitor: getIt(), settings: getIt(), notifyTrackerEvent: getIt()))
    ..registerSingleton(DeviceConfigSync(
      settings: getIt(),
      telemetry: getIt(),
      monitor: getIt(),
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
