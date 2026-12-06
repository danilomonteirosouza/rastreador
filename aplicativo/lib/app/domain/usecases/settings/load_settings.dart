import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/repositories/settings_repository.dart';

/// Loads the saved settings.
class LoadSettings {
  const LoadSettings(this._repository);

  final SettingsRepository _repository;

  Future<AppSettings> call() => _repository.load();
}
