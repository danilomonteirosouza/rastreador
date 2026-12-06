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
  }
}
