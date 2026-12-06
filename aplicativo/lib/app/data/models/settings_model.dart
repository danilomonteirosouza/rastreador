import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/entities/server_presets.dart';

/// Persisted part of [AppSettings] in the preferences (the broker password and
/// the cloud key go to the encrypted storage, see PrefsSettingsRepository).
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
    this.role,
    this.teamId,
    this.dataSource,
    this.cloudUrl,
    this.cloudToken,
    this.cloudProvider,
    this.brokerPort,
    this.brokerTls,
    this.brokerCa,
    this.brokerPresetId,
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
        role: s.role.name,
        teamId: s.teamId,
        dataSource: s.dataSource.name,
        cloudUrl: s.cloudUrl,
        cloudProvider: s.cloudProvider.name,
        brokerPort: s.brokerPort,
        brokerTls: s.brokerTls,
        brokerCa: s.brokerCa,
        brokerPresetId: s.brokerPresetId,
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
  final String? role;
  final String? teamId;
  final String? dataSource;
  final String? cloudUrl;

  /// Only read: a key saved by an older version (moved to the encrypted storage).
  final String? cloudToken;
  final String? cloudProvider;
  final int? brokerPort;
  final bool? brokerTls;
  final String? brokerCa;
  final String? brokerPresetId;

  /// Stored values over [defaults]; the password always comes from [password].
  AppSettings toEntity({required AppSettings defaults, required String password, String? cloudKey}) => AppSettings(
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
        role: AppRole.values.asNameMap()[role] ?? defaults.role,
        teamId: teamId ?? defaults.teamId,
        dataSource: DataSource.values.asNameMap()[dataSource] ?? defaults.dataSource,
        cloudUrl: cloudUrl ?? defaults.cloudUrl,
        cloudToken: cloudKey ?? cloudToken ?? defaults.cloudToken,
        cloudProvider: CloudProvider.values.asNameMap()[cloudProvider] ?? defaults.cloudProvider,
        brokerPort: brokerPort ?? defaults.brokerPort,
        brokerTls: brokerTls ?? defaults.brokerTls,
        brokerCa: brokerCa ?? defaults.brokerCa,
        brokerPresetId: brokerPresetId ?? defaults.brokerPresetId,
      );
}
