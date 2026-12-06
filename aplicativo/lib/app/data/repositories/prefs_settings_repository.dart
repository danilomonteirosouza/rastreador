import 'package:app/app/core/constants/storage_keys.dart';
import 'package:app/app/data/datasources/local/secret_store.dart';
import 'package:app/app/data/datasources/local/settings_local_datasource.dart';
import 'package:app/app/data/models/settings_model.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/repositories/settings_repository.dart';

/// Settings saved on the device: plain values in the preferences; the broker
/// password and the cloud key encrypted ([SecretStore]). A password equal to
/// the one in `secrets.dart` is not stored, so a new build's default applies.
class PrefsSettingsRepository implements SettingsRepository {
  PrefsSettingsRepository({required this.defaults, required SettingsLocalDataSource dataSource, required SecretStore secrets})
      : _dataSource = dataSource,
        _secrets = secrets;

  /// Initial values (from `secrets.dart` and the constants).
  final AppSettings defaults;
  final SettingsLocalDataSource _dataSource;
  final SecretStore _secrets;

  @override
  Future<AppSettings> load() async {
    final password = await _secrets.read(StorageKeys.secretBrokerPassword);
    final cloudKey = await _secrets.read(StorageKeys.secretCloudToken);
    return (await _dataSource.read()).toEntity(
      defaults: defaults,
      password: password == null || password.isEmpty ? defaults.password : password,
      cloudKey: cloudKey,
    );
  }

  @override
  Future<void> save(AppSettings settings) async {
    await _secrets.write(StorageKeys.secretBrokerPassword, settings.password == defaults.password ? null : settings.password);
    await _secrets.write(StorageKeys.secretCloudToken, settings.cloudToken);
    await _dataSource.write(SettingsModel.fromEntity(settings));
  }
}
