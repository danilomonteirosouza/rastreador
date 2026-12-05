import 'package:equatable/equatable.dart';

/// Configurações do aplicativo.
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

  /// Senha do broker. Não é salva no aparelho: vem do `secrets.dart` e, se
  /// alterada na tela, vale só até o aplicativo ser fechado.
  final String password;

  final String topic;
  final double radiusMeters;

  /// Telefone para alertas, com DDI (ex.: 5581999999999).
  final String alertPhone;

  /// Identificador do serviço de mapa escolhido.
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

  @override
  String toString() => 'AppSettings(host: $brokerHost, user: $username, topic: $topic, '
      'radius: $radiusMeters, phone: $alertPhone, map: $mapProviderId)';
}
