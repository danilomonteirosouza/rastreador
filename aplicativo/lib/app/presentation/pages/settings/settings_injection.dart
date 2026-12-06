import 'package:app/app/presentation/pages/settings/settings_controller.dart';
import 'package:app/app/presentation/services/device_config_sync.dart';
import 'package:app/app/presentation/services/server_migration.dart';
import 'package:get_it/get_it.dart';

/// Dependencies owned by the settings screen.
void registerSettingsDependencies(GetIt di) => di
  ..registerFactory(() => SettingsController(
        settings: di(),
        telemetry: di(),
        auth: di(),
        sendTestAlert: di(),
        discoverAlertChat: di(),
        testCloudRegistry: di(),
        herd: di(),
      ))
  ..registerFactory(() => ServerMigration(
        probeFactory: di(),
        registryOnBroker: di(),
        telemetry: di(),
        herd: di(),
        settings: di(),
        deviceConfigs: () => di<DeviceConfigSync>().currentConfigs(),
        logger: di(),
        clock: di(),
      ));
