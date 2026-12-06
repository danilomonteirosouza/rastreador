import 'dart:async';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/broker_config.dart';
import 'package:app/app/domain/entities/connection_status.dart';
import 'package:app/app/domain/usecases/telemetry/connect_to_broker.dart';
import 'package:app/app/domain/usecases/telemetry/disconnect_from_broker.dart';
import 'package:app/app/domain/usecases/telemetry/watch_telemetry.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

class TelemetryState extends Equatable {
  const TelemetryState({this.status = ConnectionStatus.disconnected, this.topic = '', this.notice, this.noticeId = 0});

  final ConnectionStatus status;

  /// Root of the device topics of the current connection.
  final String topic;

  /// One-off user message (e.g. snackbar); changes with [noticeId].
  final String? notice;
  final int noticeId;

  TelemetryState copyWith({ConnectionStatus? status, String? topic, String? notice}) => TelemetryState(
        status: status ?? this.status,
        topic: topic ?? this.topic,
        notice: notice ?? this.notice,
        noticeId: notice == null ? noticeId : noticeId + 1,
      );

  @override
  List<Object?> get props => [status, topic, notice, noticeId];
}

/// The single app-wide broker connection, observed by every screen (the herd
/// data itself lives in HerdSession).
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
    _subscription = watchTelemetry.status.listen(_onStatus);
  }

  final ConnectToBroker _connect;
  final DisconnectFromBroker _disconnect;
  late final StreamSubscription<ConnectionStatus> _subscription;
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
        emit(state.copyWith(status: ConnectionStatus.connected, notice: 'Conectado ao servidor'));
      case Failure(:final message):
        emit(state.copyWith(status: ConnectionStatus.disconnected, notice: message));
    }
  }

  Future<void> disconnect() async {
    _userDisconnect = true;
    await _disconnect();
    _userDisconnect = false;
    if (!isClosed) emit(state.copyWith(status: ConnectionStatus.disconnected, notice: 'Desconectado do servidor'));
  }

  void _onStatus(ConnectionStatus status) {
    if (isClosed || _connecting || status == state.status) return;
    final lost = state.status.isConnected && status == ConnectionStatus.disconnected && !_userDisconnect;
    emit(state.copyWith(status: status, notice: lost ? 'Conexão com o servidor perdida' : null));
  }

  @override
  Future<void> close() async {
    await _subscription.cancel();
    return super.close();
  }
}
