import 'dart:async';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/broker_config.dart';
import 'package:app/app/domain/entities/connection_status.dart';
import 'package:app/app/domain/entities/device_ack.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/telemetry_message.dart';
import 'package:app/app/domain/usecases/telemetry/connect_to_broker.dart';
import 'package:app/app/domain/usecases/telemetry/disconnect_from_broker.dart';
import 'package:app/app/domain/usecases/telemetry/watch_telemetry.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

class TelemetryState extends Equatable {
  const TelemetryState({
    this.status = ConnectionStatus.disconnected,
    this.topic = '',
    this.lastRaw,
    this.lastPosition,
    this.lastPositionAt,
    this.notice,
    this.noticeId = 0,
  });

  final ConnectionStatus status;

  /// Topic of the current connection (identifies the tracker).
  final String topic;

  /// Latest payload (recognized or not).
  final String? lastRaw;
  final GeoPoint? lastPosition;
  final DateTime? lastPositionAt;

  /// One-off user message (e.g. snackbar); changes with [noticeId].
  final String? notice;
  final int noticeId;

  TelemetryState copyWith({
    ConnectionStatus? status,
    String? topic,
    String? lastRaw,
    GeoPoint? lastPosition,
    DateTime? lastPositionAt,
    String? notice,
  }) =>
      TelemetryState(
        status: status ?? this.status,
        topic: topic ?? this.topic,
        lastRaw: lastRaw ?? this.lastRaw,
        lastPosition: lastPosition ?? this.lastPosition,
        lastPositionAt: lastPositionAt ?? this.lastPositionAt,
        notice: notice ?? this.notice,
        noticeId: notice == null ? noticeId : noticeId + 1,
      );

  @override
  List<Object?> get props => [status, topic, lastRaw, lastPosition, lastPositionAt, notice, noticeId];
}

/// The single app-wide broker session, observed by every screen.
///
/// * While connecting, new connect requests are ignored.
/// * While connected, connecting is blocked: only disconnecting is allowed.
class TelemetrySession extends Cubit<TelemetryState> {
  TelemetrySession({
    required ConnectToBroker connectToBroker,
    required DisconnectFromBroker disconnectFromBroker,
    required WatchTelemetry watchTelemetry,
  })  : _connect = connectToBroker,
        _disconnect = disconnectFromBroker,
        super(const TelemetryState()) {
    _subscriptions = [
      watchTelemetry.status.listen(_onStatus),
      watchTelemetry.messages.listen(_onMessage),
      watchTelemetry.acks.listen(_onAck),
    ];
  }

  final ConnectToBroker _connect;
  final DisconnectFromBroker _disconnect;
  late final List<StreamSubscription<Object?>> _subscriptions;
  bool _connecting = false;
  bool _userDisconnect = false;

  Future<void> connect(BrokerConfig config) async {
    if (_connecting || state.status.isConnected) return;
    _connecting = true;
    _userDisconnect = true; // the previous teardown is part of the reconnection
    emit(state.copyWith(topic: config.topic, status: ConnectionStatus.connecting));
    final result = await _connect(config);
    _userDisconnect = false;
    _connecting = false;
    if (isClosed) return;
    switch (result) {
      case Success():
        emit(state.copyWith(status: ConnectionStatus.connected, notice: 'Conectado ao broker; tópico ${config.topic}'));
      case Failure(:final message):
        emit(state.copyWith(status: ConnectionStatus.disconnected, notice: message));
    }
  }

  Future<void> disconnect() async {
    _userDisconnect = true;
    await _disconnect();
    _userDisconnect = false;
    if (!isClosed) emit(state.copyWith(status: ConnectionStatus.disconnected, notice: 'MQTT desconectado'));
  }

  void _onStatus(ConnectionStatus status) {
    if (isClosed || _connecting || status == state.status) return;
    final lost = state.status.isConnected && status == ConnectionStatus.disconnected && !_userDisconnect;
    emit(state.copyWith(status: status, notice: lost ? 'MQTT desconectado' : null));
  }

  /// SMS sent by the device itself (or why it could not send) as a notice.
  void _onAck(DeviceAck ack) {
    if (isClosed || ack.command != 'sms') return;
    emit(state.copyWith(notice: smsNotice(ack)));
  }

  /// User-facing text (Portuguese) for an SMS acknowledgment of the device.
  static String smsNotice(DeviceAck ack) {
    final to = RegExp(r'\*{3}\d+').firstMatch(ack.detail)?.group(0);
    final suffix = to == null ? '' : ' para $to';
    if (!ack.ok) return 'A placa não conseguiu enviar o SMS: ${ack.detail}';
    final d = ack.detail;
    if (d.contains('geofence alert')) return 'A placa enviou o SMS de alerta (saiu da área)$suffix';
    if (d.contains('4G connection')) return 'A placa enviou o SMS de conexão ao 4G$suffix';
    if (d.contains('test SMS')) return 'A placa enviou o SMS de teste$suffix';
    return 'A placa enviou um SMS$suffix';
  }

  void _onMessage(TelemetryMessage message) {
    if (isClosed) return;
    emit(state.copyWith(
      lastRaw: message.raw,
      lastPosition: message.position,
      lastPositionAt: message.position == null ? null : message.receivedAt,
    ));
  }

  @override
  Future<void> close() async {
    for (final s in _subscriptions) {
      await s.cancel();
    }
    return super.close();
  }
}
