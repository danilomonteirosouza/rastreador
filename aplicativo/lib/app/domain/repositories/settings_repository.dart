import 'package:app/app/domain/entities/app_settings.dart';

/// Settings persistence contract.
abstract interface class SettingsRepository {
  Future<AppSettings> load();

  Future<void> save(AppSettings settings);
}
