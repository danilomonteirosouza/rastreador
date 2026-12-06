import 'package:app/app/presentation/pages/settings/settings_controller.dart';
import 'package:get_it/get_it.dart';

/// Dependencies owned by the settings screen.
void registerSettingsDependencies(GetIt di) =>
    di.registerFactory(() => SettingsController(
          settings: di(),
          telemetry: di(),
          monitor: di(),
          auth: di(),
          sendTestAlert: di(),
          discoverAlertChat: di(),
        ));
