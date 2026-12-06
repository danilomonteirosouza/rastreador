import 'package:app/app/domain/entities/app_settings.dart';

/// Persisted part of [AppSettings] (everything but the broker password).
class SettingsModel {
  const SettingsModel({
    this.brokerHost,
    this.username,
    this.topic,
    this.radiusMeters,
    this.alertPhone,
    this.mapProviderId,
    this.alertServiceId,
    this.alertApiKey,
    this.alertChatId,
  });

  factory SettingsModel.fromEntity(AppSettings s) => SettingsModel(
        brokerHost: s.brokerHost,
        username: s.username,
        topic: s.topic,
        radiusMeters: s.radiusMeters,
        alertPhone: s.alertPhone,
        mapProviderId: s.mapProviderId,
        alertServiceId: s.alertServiceId,
        alertApiKey: s.alertApiKey,
        alertChatId: s.alertChatId,
      );

  final String? brokerHost;
  final String? username;
  final String? topic;
  final double? radiusMeters;
  final String? alertPhone;
  final String? mapProviderId;
  final String? alertServiceId;
  final String? alertApiKey;
  final String? alertChatId;

  /// Stored values over [defaults]; the password always comes from [password].
  AppSettings toEntity({required AppSettings defaults, required String password}) => AppSettings(
        brokerHost: brokerHost ?? defaults.brokerHost,
        username: username ?? defaults.username,
        password: password,
        topic: topic ?? defaults.topic,
        radiusMeters: radiusMeters ?? defaults.radiusMeters,
        alertPhone: alertPhone ?? defaults.alertPhone,
        mapProviderId: mapProviderId ?? defaults.mapProviderId,
        alertServiceId: alertServiceId ?? defaults.alertServiceId,
        alertApiKey: alertApiKey ?? defaults.alertApiKey,
        alertChatId: alertChatId ?? defaults.alertChatId,
      );
}
