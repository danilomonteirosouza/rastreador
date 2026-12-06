import 'package:equatable/equatable.dart';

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
  });

  final String brokerHost;
  final String username;

  /// Broker password. Never persisted: it comes from `secrets.dart` and, when
  /// edited on screen, lasts only while the app is running.
  final String password;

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
      );

  @override
  List<Object?> get props => [brokerHost, username, password, topic, radiusMeters, alertPhone, mapProviderId, alertServiceId, alertApiKey, alertChatId];

  /// Safe for logs (no password).
  @override
  String toString() => 'AppSettings(host: $brokerHost, user: $username, topic: $topic, '
      'radius: $radiusMeters, phone: $alertPhone, map: $mapProviderId, alerts: $alertServiceId, '
      'chat: $alertChatId, alertKey: ${alertApiKey.isEmpty ? '-' : '***'})';
}
