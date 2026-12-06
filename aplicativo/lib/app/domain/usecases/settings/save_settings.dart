import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/repositories/settings_repository.dart';

/// Saves the settings (the broker password is never persisted).
class SaveSettings {
  const SaveSettings(this._repository);

  final SettingsRepository _repository;

  Future<void> call(AppSettings settings) => _repository.save(settings);
}
