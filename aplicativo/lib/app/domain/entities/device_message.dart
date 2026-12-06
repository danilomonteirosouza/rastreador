import 'package:app/app/domain/entities/device_ack.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/domain/entities/network_report.dart';
import 'package:equatable/equatable.dart';

/// A message from one board (rastreador/<id>/<channel>).
sealed class DeviceMessage extends Equatable {
  const DeviceMessage(this.deviceId, this.receivedAt);

  final String deviceId;
  final DateTime receivedAt;
}

/// rastreador/<id>/info (retained): model and firmware.
final class DeviceInfoReceived extends DeviceMessage {
  const DeviceInfoReceived(super.deviceId, super.receivedAt, this.info);
  final DeviceInfo info;
  @override
  List<Object?> get props => [deviceId, receivedAt, info];
}

/// rastreador/<id>/status (retained): online/offline.
final class DeviceStatusReceived extends DeviceMessage {
  const DeviceStatusReceived(super.deviceId, super.receivedAt, {required this.online, this.network = ''});
  final bool online;
  final String network;
  @override
  List<Object?> get props => [deviceId, receivedAt, online, network];
}

/// rastreador/<id>/pos: a position.
final class DevicePositionReceived extends DeviceMessage {
  const DevicePositionReceived(super.deviceId, super.receivedAt, this.position);
  final GeoPoint position;
  @override
  List<Object?> get props => [deviceId, receivedAt, position];
}

/// rastreador/<id>/ack: command, SMS or setup acknowledgment.
final class DeviceAckReceived extends DeviceMessage {
  const DeviceAckReceived(super.deviceId, super.receivedAt, this.ack);
  final DeviceAck ack;
  @override
  List<Object?> get props => [deviceId, receivedAt, ack];
}

/// rastreador/<id>/net: network report (statusRede).
final class DeviceNetworkReport extends DeviceMessage {
  const DeviceNetworkReport(super.deviceId, super.receivedAt, this.raw);
  final String raw;
  NetworkReport? get report => NetworkReport.tryParse(raw);
  @override
  List<Object?> get props => [deviceId, receivedAt, raw];
}

/// rastreador/<id>/ports (retained): free, used and reserved GPIOs of the board.
final class DevicePortsReceived extends DeviceMessage {
  const DevicePortsReceived(super.deviceId, super.receivedAt, this.ports);
  final PortMap ports;
  @override
  List<Object?> get props => [deviceId, receivedAt, ports];
}

/// A record of the shared register kept on the broker
/// (`<root>/_registro/<kind>/<id>`); [json] empty = removed.
class RegistryRecord extends Equatable {
  const RegistryRecord(this.kind, this.id, this.json);
  final String kind;
  final String id;
  final String json;
  @override
  List<Object?> get props => [kind, id, json];
}
