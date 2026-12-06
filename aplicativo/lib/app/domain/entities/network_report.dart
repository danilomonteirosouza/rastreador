import 'dart:convert';

import 'package:equatable/equatable.dart';

/// What a board reports on `<root>/<id>/net` (command "statusRede"): which
/// network it uses, carrier/APN/signal, Wi-Fi, SMS recipients and server.
class NetworkReport extends Equatable {
  const NetworkReport({
    this.active = '',
    this.summary = '',
    this.cellConnected = false,
    this.cellName = '',
    this.cellApn = '',
    this.cellSignalDbm,
    this.cellIp = '',
    this.wifiConnected = false,
    this.wifiName = '',
    this.wifiSignalDbm,
    this.smsTo = '',
    this.broker = '',
  });

  final String active;
  final String summary;
  final bool cellConnected;
  final String cellName;
  final String cellApn;
  final int? cellSignalDbm;
  final String cellIp;
  final bool wifiConnected;
  final String wifiName;
  final int? wifiSignalDbm;

  /// Recipients as the board shows them (masked: "***4051, ***3033").
  final String smsTo;
  final String broker;

  /// `null` when [raw] is not a network report.
  static NetworkReport? tryParse(String raw) {
    try {
      final j = jsonDecode(raw);
      if (j is! Map<String, dynamic> || j['type'] != 'network_status') return null;
      final cell = j['cellular'] is Map<String, dynamic> ? j['cellular'] as Map<String, dynamic> : const <String, dynamic>{};
      final wifi = j['wifi'] is Map<String, dynamic> ? j['wifi'] as Map<String, dynamic> : const <String, dynamic>{};
      final alerts = j['alerts'] is Map<String, dynamic> ? j['alerts'] as Map<String, dynamic> : const <String, dynamic>{};
      final setup = j['setup'] is Map<String, dynamic> ? j['setup'] as Map<String, dynamic> : const <String, dynamic>{};
      return NetworkReport(
        active: '${j['active'] ?? ''}',
        summary: '${j['summary'] ?? ''}',
        cellConnected: cell['connected'] == true,
        cellName: '${cell['name'] ?? ''}',
        cellApn: '${cell['apn'] ?? ''}',
        cellSignalDbm: (cell['signal_dbm'] as num?)?.toInt(),
        cellIp: '${cell['ip'] ?? ''}',
        wifiConnected: wifi['connected'] == true,
        wifiName: '${wifi['name'] ?? ''}',
        wifiSignalDbm: (wifi['signal_dbm'] as num?)?.toInt(),
        smsTo: '${alerts['sms_to'] ?? ''}',
        broker: '${setup['broker'] ?? ''}',
      );
    } on FormatException {
      return null;
    }
  }

  @override
  List<Object?> get props =>
      [active, summary, cellConnected, cellName, cellApn, cellSignalDbm, cellIp, wifiConnected, wifiName, wifiSignalDbm, smsTo, broker];
}
