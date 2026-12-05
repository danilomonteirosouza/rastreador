import 'package:shared_preferences/shared_preferences.dart';

import '../domain/app_settings.dart';
import '../domain/settings_repository.dart';

/// Guarda as configurações no armazenamento local do aparelho.
///
/// A senha nunca é gravada: [load] devolve sempre a senha de [defaults].
class SharedPreferencesSettingsRepository implements SettingsRepository {
  SharedPreferencesSettingsRepository({
    required this.defaults,
    SharedPreferencesAsync? preferences,
  }) : _prefs = preferences ?? SharedPreferencesAsync();

  /// Valores iniciais (vindos do `secrets.dart` e do código).
  final AppSettings defaults;
  final SharedPreferencesAsync _prefs;
  String? _sessionPassword;

  static const _prefix = 'bovitrace.';
  static const _host = '${_prefix}broker_host';
  static const _user = '${_prefix}username';
  static const _topic = '${_prefix}topic';
  static const _radius = '${_prefix}radius_m';
  static const _phone = '${_prefix}alert_phone';
  static const _map = '${_prefix}map_provider';

  @override
  Future<AppSettings> load() async => AppSettings(
        brokerHost: await _prefs.getString(_host) ?? defaults.brokerHost,
        username: await _prefs.getString(_user) ?? defaults.username,
        password: _sessionPassword ?? defaults.password,
        topic: await _prefs.getString(_topic) ?? defaults.topic,
        radiusMeters: await _prefs.getDouble(_radius) ?? defaults.radiusMeters,
        alertPhone: await _prefs.getString(_phone) ?? defaults.alertPhone,
        mapProviderId: await _prefs.getString(_map) ?? defaults.mapProviderId,
      );

  @override
  Future<void> save(AppSettings settings) async {
    _sessionPassword = settings.password;
    await _prefs.setString(_host, settings.brokerHost);
    await _prefs.setString(_user, settings.username);
    await _prefs.setString(_topic, settings.topic);
    await _prefs.setDouble(_radius, settings.radiusMeters);
    await _prefs.setString(_phone, settings.alertPhone);
    await _prefs.setString(_map, settings.mapProviderId);
  }
}
