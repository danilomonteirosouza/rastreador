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

  AppSettings copyWith({
    String? brokerHost,
    String? username,
    String? password,
    String? topic,
    double? radiusMeters,
    String? alertPhone,
    String? mapProviderId,
  }) =>
      AppSettings(
        brokerHost: brokerHost ?? this.brokerHost,
        username: username ?? this.username,
        password: password ?? this.password,
        topic: topic ?? this.topic,
        radiusMeters: radiusMeters ?? this.radiusMeters,
        alertPhone: alertPhone ?? this.alertPhone,
        mapProviderId: mapProviderId ?? this.mapProviderId,
      );

  @override
  List<Object?> get props => [brokerHost, username, password, topic, radiusMeters, alertPhone, mapProviderId];

  /// Safe for logs (no password).
  @override
  String toString() => 'AppSettings(host: $brokerHost, user: $username, topic: $topic, '
      'radius: $radiusMeters, phone: $alertPhone, map: $mapProviderId)';
}
