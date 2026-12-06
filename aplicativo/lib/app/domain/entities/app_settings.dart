import 'package:app/app/domain/entities/broker_config.dart';
import 'package:app/app/domain/entities/server_presets.dart';
import 'package:equatable/equatable.dart';

/// What a person may do in the app (set by the Admin, see [UserAccess]):
/// - admin: everything (servers, board network, users and profiles);
/// - manager: herd, areas, teams, outputs, alerts and supervision phones;
/// - employee: sees and operates only the animals of their team.
enum AppRole { admin, manager, employee }

enum DataSource { mqtt, cloud }

/// User-editable settings.
class AppSettings extends Equatable {
  const AppSettings({
    required this.brokerHost,
    required this.username,
    required this.password,
    required this.topic,
    required this.radiusMeters,
    required this.alertPhone,
    required this.mapProviderId,
    this.alertServiceId = '',
    this.alertApiKey = '',
    this.alertChatId = '',
    this.role = AppRole.employee,
    this.teamId = '',
    this.dataSource = DataSource.mqtt,
    this.cloudUrl = '',
    this.cloudToken = '',
    this.cloudProvider = CloudProvider.api,
    this.brokerPort = 8883,
    this.brokerTls = true,
    this.brokerCa = '',
    this.brokerPresetId = 'hivemq',
  });

  final String brokerHost;
  final String username;

  /// Broker password: from `secrets.dart` until the Admin switches servers; then
  /// kept encrypted on the phone (Android Keystore), never in plain preferences.
  final String password;

  final int brokerPort;
  final bool brokerTls;

  /// Root certificate (PEM) of a broker outside the public authorities.
  final String brokerCa;

  /// Provider chosen in the server switch (see [BrokerPreset]).
  final String brokerPresetId;

  final String topic;
  final double radiusMeters;

  /// Alert phone with country code (e.g. 5581999999999).
  final String alertPhone;

  /// Selected map service id.
  final String mapProviderId;

  /// Selected alert service id (empty = default service).
  final String alertServiceId;

  /// Recipient's personal key for the alert service (e.g. CallMeBot).
  final String alertApiKey;

  /// Chat that receives the alerts (e.g. Telegram).
  final String alertChatId;

  /// Profile of the signed-in person, taken from the shared register (the Admin
  /// sets it); kept here so the app works the same while offline.
  final AppRole role;
  final String teamId;

  /// Where the shared register lives: the MQTT broker (default) or a cloud server.
  final DataSource dataSource;
  final String cloudUrl;

  /// Cloud register key (kept encrypted, like the broker password).
  final String cloudToken;
  final CloudProvider cloudProvider;

  /// Sees only the animals of [teamId] (none while the Admin has not set a team).
  bool get isEmployee => role == AppRole.employee;

  /// Herd, areas, teams, outputs, alerts and supervision phones.
  bool get canManage => role != AppRole.employee;

  /// Servers, board network, data source, users and profiles.
  bool get isAdmin => role == AppRole.admin;

  /// Connection of the app to the broker.
  BrokerConfig get brokerConfig => BrokerConfig(
        host: brokerHost,
        port: brokerPort,
        tls: brokerTls,
        caPem: brokerCa,
        username: username,
        password: password,
        topic: topic,
      );

  AppSettings copyWith({
    String? brokerHost,
    String? username,
    String? password,
    String? topic,
    double? radiusMeters,
    String? alertPhone,
    String? mapProviderId,
    String? alertServiceId,
    String? alertApiKey,
    String? alertChatId,
    AppRole? role,
    String? teamId,
    DataSource? dataSource,
    String? cloudUrl,
    String? cloudToken,
    CloudProvider? cloudProvider,
    int? brokerPort,
    bool? brokerTls,
    String? brokerCa,
    String? brokerPresetId,
  }) =>
      AppSettings(
        brokerHost: brokerHost ?? this.brokerHost,
        username: username ?? this.username,
        password: password ?? this.password,
        topic: topic ?? this.topic,
        radiusMeters: radiusMeters ?? this.radiusMeters,
        alertPhone: alertPhone ?? this.alertPhone,
        mapProviderId: mapProviderId ?? this.mapProviderId,
        alertServiceId: alertServiceId ?? this.alertServiceId,
        alertApiKey: alertApiKey ?? this.alertApiKey,
        alertChatId: alertChatId ?? this.alertChatId,
        role: role ?? this.role,
        teamId: teamId ?? this.teamId,
        dataSource: dataSource ?? this.dataSource,
        cloudUrl: cloudUrl ?? this.cloudUrl,
        cloudToken: cloudToken ?? this.cloudToken,
        cloudProvider: cloudProvider ?? this.cloudProvider,
        brokerPort: brokerPort ?? this.brokerPort,
        brokerTls: brokerTls ?? this.brokerTls,
        brokerCa: brokerCa ?? this.brokerCa,
        brokerPresetId: brokerPresetId ?? this.brokerPresetId,
      );

  @override
  List<Object?> get props => [brokerHost, username, password, topic, radiusMeters, alertPhone, mapProviderId, alertServiceId, alertApiKey, alertChatId, role, teamId, dataSource, cloudUrl, cloudToken, cloudProvider, brokerPort, brokerTls, brokerCa, brokerPresetId];

  /// Safe for logs (no password).
  @override
  String toString() => 'AppSettings(host: $brokerHost:$brokerPort${brokerTls ? '' : ' (no TLS)'}, user: $username, topic: $topic, '
      'radius: $radiusMeters, phone: $alertPhone, map: $mapProviderId, alerts: $alertServiceId, '
      'chat: $alertChatId, alertKey: ${alertApiKey.isEmpty ? '-' : '***'})';
}
