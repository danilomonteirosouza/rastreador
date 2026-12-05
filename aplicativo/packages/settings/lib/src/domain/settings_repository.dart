import 'app_settings.dart';

/// Porta de persistência das configurações.
abstract interface class SettingsRepository {
  Future<AppSettings> load();

  Future<void> save(AppSettings settings);
}
