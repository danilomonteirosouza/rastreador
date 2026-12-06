import 'dart:convert';

import 'package:equatable/equatable.dart';

/// Acknowledgment published by the device on `<topic>/ack`, e.g.
/// {"type":"ack","cmd":"sms","status":"ok","detail":"geofence alert sent to ***3033","network":"4G"}.
class DeviceAck extends Equatable {
  const DeviceAck({required this.command, required this.status, required this.detail, this.network = ''});

  final String command;

  /// `ok`, `failed` or `ignored`.
  final String status;
  final String detail;
  final String network;

  bool get ok => status == 'ok';

  /// `null` when [raw] is not an ACK.
  static DeviceAck? tryParse(String raw) {
    try {
      final json = jsonDecode(raw);
      if (json is! Map<String, dynamic> || json['type'] != 'ack') return null;
      return DeviceAck(
        command: '${json['cmd'] ?? ''}',
        status: '${json['status'] ?? ''}',
        detail: '${json['detail'] ?? ''}',
        network: '${json['network'] ?? ''}',
      );
    } on FormatException {
      return null;
    }
  }

  @override
  List<Object?> get props => [command, status, detail, network];
}
