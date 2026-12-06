import 'dart:convert';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';

/// Publishes the output list of one board, retained, on `<root>/<id>/outputs`.
class PublishOutputs {
  const PublishOutputs(this._repository);
  final TelemetryRepository _repository;
  Future<Result<void>> call({required String root, required String deviceId, required List<OutputSpec> outputs}) =>
      _repository.publish(
        '$root/$deviceId/outputs',
        jsonEncode({'outputs': [for (final o in outputs) o.toJson()]}),
        retain: true,
      );
}

/// Receives only some boards (an employee's team); `null` = every board.
class FollowDevices {
  const FollowDevices(this._repository);
  final TelemetryRepository _repository;
  Future<void> call(Set<String>? ids) => _repository.followDevices(ids);
}

/// Network settings for the boards (only the parts given are changed).
class NetworkSetup {
  const NetworkSetup({
    this.wifiSsid,
    this.wifiPass,
    this.apn,
    this.apnUser,
    this.apnPass,
    this.brokerHost,
    this.brokerUser,
    this.brokerPass,
    this.brokerPort,
    this.brokerTls,
    this.brokerCa,
  });

  /// The whole broker part of [s] (server switch).
  factory NetworkSetup.broker(AppSettings s) => NetworkSetup(
        brokerHost: s.brokerHost,
        brokerUser: s.username,
        brokerPass: s.password,
        brokerPort: s.brokerPort,
        brokerTls: s.brokerTls,
        brokerCa: s.brokerCa,
      );

  final String? wifiSsid;
  final String? wifiPass;

  /// Empty = automatic (carrier from the SIM).
  final String? apn;
  final String? apnUser;
  final String? apnPass;
  final String? brokerHost;
  final String? brokerUser;
  final String? brokerPass;
  final int? brokerPort;
  final bool? brokerTls;

  /// Root certificate (PEM) for the board; "" = its built-in bundle.
  final String? brokerCa;

  Map<String, Object?> toJson(int version) => {
        'v': version,
        if (wifiSsid != null) 'wifi': {'ssid': wifiSsid, 'pass': wifiPass ?? ''},
        if (apn != null) 'apn': {'name': apn, 'user': apnUser ?? '', 'pass': apnPass ?? ''},
        if (brokerHost != null)
          'mqtt': {
            'host': brokerHost,
            'user': brokerUser ?? '',
            'pass': brokerPass ?? '',
            if (brokerPort != null) 'port': brokerPort,
            if (brokerTls != null) 'tls': brokerTls,
            if (brokerCa != null) 'ca': brokerCa,
          },
      };
}

/// Sends network settings to one board (retained on `<root>/<id>/setup`); the
/// board applies them with a safety net (rolls back if it cannot connect).
class PublishSetup {
  const PublishSetup(this._repository);
  final TelemetryRepository _repository;
  Future<Result<void>> call({required String root, required String deviceId, required NetworkSetup setup, required int version}) =>
      _repository.publish('$root/$deviceId/setup', jsonEncode(setup.toJson(version)), retain: true);

  /// Removes the retained copy once the board confirmed (it holds passwords).
  Future<Result<void>> clear({required String root, required String deviceId}) =>
      _repository.publish('$root/$deviceId/setup', '', retain: true);
}
