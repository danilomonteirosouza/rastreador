import 'package:app/app/data/datasources/local/settings_local_datasource.dart';
import 'package:app/app/data/models/settings_model.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/repositories/settings_repository.dart';

/// Settings saved on the device. The broker password is never written: it
/// comes from [defaults] and, if changed on screen, lives only in memory.
class PrefsSettingsRepository implements SettingsRepository {
  PrefsSettingsRepository({required this.defaults, required SettingsLocalDataSource dataSource})
      : _dataSource = dataSource;

  /// Initial values (from `secrets.dart` and the constants).
  final AppSettings defaults;
  final SettingsLocalDataSource _dataSource;
  String? _sessionPassword;

  @override
  Future<AppSettings> load() async =>
      (await _dataSource.read()).toEntity(defaults: defaults, password: _sessionPassword ?? defaults.password);

  @override
  Future<void> save(AppSettings settings) async {
    _sessionPassword = settings.password;
    await _dataSource.write(SettingsModel.fromEntity(settings));
  }
}
