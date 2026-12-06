import 'package:app/app/core/constants/storage_keys.dart';
import 'package:app/app/data/models/settings_model.dart';
import 'package:shared_preferences/shared_preferences.dart';

/// Settings stored in the device preferences.
class SettingsLocalDataSource {
  SettingsLocalDataSource({SharedPreferencesAsync? preferences}) : _prefs = preferences ?? SharedPreferencesAsync();

  final SharedPreferencesAsync _prefs;

  Future<SettingsModel> read() async => SettingsModel(
        brokerHost: await _prefs.getString(StorageKeys.brokerHost),
        username: await _prefs.getString(StorageKeys.username),
        topic: await _prefs.getString(StorageKeys.topic),
        radiusMeters: await _prefs.getDouble(StorageKeys.radiusMeters),
        alertPhone: await _prefs.getString(StorageKeys.alertPhone),
        mapProviderId: await _prefs.getString(StorageKeys.mapProvider),
        alertServiceId: await _prefs.getString(StorageKeys.alertService),
        alertApiKey: await _prefs.getString(StorageKeys.alertApiKey),
        alertChatId: await _prefs.getString(StorageKeys.alertChatId),
        role: await _prefs.getString(StorageKeys.role),
        teamId: await _prefs.getString(StorageKeys.teamId),
        dataSource: await _prefs.getString(StorageKeys.dataSource),
        cloudUrl: await _prefs.getString(StorageKeys.cloudUrl),
        cloudToken: await _prefs.getString(StorageKeys.cloudToken),
        cloudProvider: await _prefs.getString(StorageKeys.cloudProvider),
        brokerPort: await _prefs.getInt(StorageKeys.brokerPort),
        brokerTls: await _prefs.getBool(StorageKeys.brokerTls),
        brokerCa: await _prefs.getString(StorageKeys.brokerCa),
        brokerPresetId: await _prefs.getString(StorageKeys.brokerPreset),
      );

  Future<void> write(SettingsModel m) async {
    if (m.brokerHost != null) await _prefs.setString(StorageKeys.brokerHost, m.brokerHost!);
    if (m.username != null) await _prefs.setString(StorageKeys.username, m.username!);
    if (m.topic != null) await _prefs.setString(StorageKeys.topic, m.topic!);
    if (m.radiusMeters != null) await _prefs.setDouble(StorageKeys.radiusMeters, m.radiusMeters!);
    if (m.alertPhone != null) await _prefs.setString(StorageKeys.alertPhone, m.alertPhone!);
    if (m.mapProviderId != null) await _prefs.setString(StorageKeys.mapProvider, m.mapProviderId!);
    if (m.alertServiceId != null) await _prefs.setString(StorageKeys.alertService, m.alertServiceId!);
    if (m.alertApiKey != null) await _prefs.setString(StorageKeys.alertApiKey, m.alertApiKey!);
    if (m.alertChatId != null) await _prefs.setString(StorageKeys.alertChatId, m.alertChatId!);
    if (m.role != null) await _prefs.setString(StorageKeys.role, m.role!);
    if (m.teamId != null) await _prefs.setString(StorageKeys.teamId, m.teamId!);
    if (m.dataSource != null) await _prefs.setString(StorageKeys.dataSource, m.dataSource!);
    if (m.cloudUrl != null) await _prefs.setString(StorageKeys.cloudUrl, m.cloudUrl!);
    // The cloud key lives in the encrypted storage: drop any old plain copy.
    await _prefs.remove(StorageKeys.cloudToken);
    if (m.cloudProvider != null) await _prefs.setString(StorageKeys.cloudProvider, m.cloudProvider!);
    if (m.brokerPort != null) await _prefs.setInt(StorageKeys.brokerPort, m.brokerPort!);
    if (m.brokerTls != null) await _prefs.setBool(StorageKeys.brokerTls, m.brokerTls!);
    if (m.brokerCa != null) await _prefs.setString(StorageKeys.brokerCa, m.brokerCa!);
    if (m.brokerPresetId != null) await _prefs.setString(StorageKeys.brokerPreset, m.brokerPresetId!);
  }
}
