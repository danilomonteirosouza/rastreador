import 'dart:async';

import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

import '../../domain/entities/broker_config.dart';
import '../../domain/entities/connection_status.dart';
import '../../domain/entities/telemetry_message.dart';
import '../../domain/repositories/telemetry_repository.dart';
import '../../domain/usecases/connect_to_broker.dart';
import '../../domain/usecases/disconnect_from_broker.dart';

// ---------------------------------------------------------------- eventos

sealed class TelemetryEvent extends Equatable {
  const TelemetryEvent();

  @override
  List<Object?> get props => [];
}

/// Pedido do usuário para conectar (ou reconectar) com [config].
final class TelemetryConnectRequested extends TelemetryEvent {
  const TelemetryConnectRequested(this.config);

  final BrokerConfig config;

  @override
  List<Object?> get props => [config];
}

/// Pedido do usuário para desconectar.
final class TelemetryDisconnectRequested extends TelemetryEvent {
  const TelemetryDisconnectRequested();
}

final class _StatusChanged extends TelemetryEvent {
  const _StatusChanged(this.status);

  final ConnectionStatus status;

  @override
  List<Object?> get props => [status];
}

final class _MessageReceived extends TelemetryEvent {
  const _MessageReceived(this.message);

  final TelemetryMessage message;

  @override
  List<Object?> get props => [message];
}

// ---------------------------------------------------------------- estado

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

  /// Tópico da conexão atual (identifica o rastreador).
  final String topic;

  /// Texto da última mensagem recebida (reconhecida ou não).
  final String? lastRaw;

  final GeoPoint? lastPosition;
  final DateTime? lastPositionAt;

  /// Aviso pontual para a interface (ex.: SnackBar); muda a cada [noticeId].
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

// ---------------------------------------------------------------- bloc

/// Coordena a conexão com o broker e expõe a última posição recebida.
class TelemetryBloc extends Bloc<TelemetryEvent, TelemetryState> {
  TelemetryBloc({required TelemetryRepository repository})
      : _repository = repository,
        _connect = ConnectToBroker(repository),
        _disconnect = DisconnectFromBroker(repository),
        super(const TelemetryState()) {
    on<TelemetryConnectRequested>(_onConnect);
    on<TelemetryDisconnectRequested>(_onDisconnect);
    on<_StatusChanged>(_onStatus);
    on<_MessageReceived>(_onMessage);
    _subscriptions = [
      _repository.status.listen((s) => add(_StatusChanged(s))),
      _repository.messages.listen((m) => add(_MessageReceived(m))),
    ];
  }

  final TelemetryRepository _repository;
  final ConnectToBroker _connect;
  final DisconnectFromBroker _disconnect;
  late final List<StreamSubscription<Object?>> _subscriptions;
  bool _userDisconnect = false;

  /// Conexão em andamento: novos pedidos e oscilações de estado são ignorados.
  bool _connecting = false;

  Future<void> _onConnect(TelemetryConnectRequested event, Emitter<TelemetryState> emit) async {
    // Já conectado ou conectando: só é permitido desconectar.
    if (_connecting || state.status.isConnected) return;
    _connecting = true;
    _userDisconnect = true; // a desconexão prévia faz parte da reconexão
    emit(state.copyWith(topic: event.config.topic, status: ConnectionStatus.connecting));
    final result = await _connect(event.config);
    _userDisconnect = false;
    _connecting = false;
    if (isClosed) return;
    switch (result) {
      case Success():
        emit(state.copyWith(
          status: ConnectionStatus.connected,
          notice: 'Conectado ao broker; tópico ${event.config.topic}',
        ));
      case Failure(:final message):
        emit(state.copyWith(status: ConnectionStatus.disconnected, notice: message));
    }
  }

  Future<void> _onDisconnect(TelemetryDisconnectRequested event, Emitter<TelemetryState> emit) async {
    _userDisconnect = true;
    await _disconnect();
    _userDisconnect = false;
    emit(state.copyWith(status: ConnectionStatus.disconnected, notice: 'MQTT desconectado'));
  }

  void _onStatus(_StatusChanged event, Emitter<TelemetryState> emit) {
    if (_connecting || event.status == state.status) return;
    final lostUnexpectedly = state.status.isConnected &&
        event.status == ConnectionStatus.disconnected &&
        !_userDisconnect;
    emit(state.copyWith(
      status: event.status,
      notice: lostUnexpectedly ? 'MQTT desconectado' : null,
    ));
  }

  void _onMessage(_MessageReceived event, Emitter<TelemetryState> emit) {
    final message = event.message;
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
