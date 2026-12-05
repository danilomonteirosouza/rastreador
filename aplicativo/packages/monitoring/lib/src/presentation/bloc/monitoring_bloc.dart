import 'dart:async';

import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

import '../../domain/geofence.dart';
import '../../domain/geofence_monitor.dart';
import '../../domain/offline_watchdog.dart';

// ---------------------------------------------------------------- eventos

sealed class MonitoringEvent extends Equatable {
  const MonitoringEvent();

  @override
  List<Object?> get props => [];
}

/// Nova posição do rastreador [trackerId] recebida em [at].
final class MonitoringPositionReceived extends MonitoringEvent {
  const MonitoringPositionReceived({required this.position, required this.trackerId, required this.at});

  final GeoPoint position;
  final String trackerId;
  final DateTime at;

  @override
  List<Object?> get props => [position, trackerId, at];
}

final class MonitoringRadiusChanged extends MonitoringEvent {
  const MonitoringRadiusChanged(this.radiusMeters);

  final double radiusMeters;

  @override
  List<Object?> get props => [radiusMeters];
}

/// Usar a última posição recebida como novo centro da cerca.
final class MonitoringRecenterRequested extends MonitoringEvent {
  const MonitoringRecenterRequested();
}

/// Mudança na conexão com o broker (rearma os alertas ao conectar).
final class MonitoringConnectionChanged extends MonitoringEvent {
  const MonitoringConnectionChanged({required this.connected, required this.trackerId});

  final bool connected;
  final String trackerId;

  @override
  List<Object?> get props => [connected, trackerId];
}

final class _Tick extends MonitoringEvent {
  const _Tick();
}

// ---------------------------------------------------------------- estado

class MonitoringState extends Equatable {
  const MonitoringState({
    required this.radiusMeters,
    this.geofence,
    this.lastPosition,
    this.lastCheck,
    this.notice,
    this.noticeId = 0,
  });

  final double radiusMeters;
  final Geofence? geofence;
  final GeoPoint? lastPosition;
  final GeofenceCheck? lastCheck;
  final String? notice;
  final int noticeId;

  GeoPoint? get center => geofence?.center;

  MonitoringState next({
    required GeofenceMonitor monitor,
    GeoPoint? lastPosition,
    String? notice,
  }) =>
      MonitoringState(
        radiusMeters: monitor.radiusMeters,
        geofence: monitor.geofence,
        lastPosition: lastPosition ?? this.lastPosition,
        lastCheck: monitor.lastCheck,
        notice: notice ?? this.notice,
        noticeId: notice == null ? noticeId : noticeId + 1,
      );

  @override
  List<Object?> get props => [radiusMeters, geofence, lastPosition, lastCheck, notice, noticeId];
}

// ---------------------------------------------------------------- bloc

/// Aplica as regras de monitoramento e publica os [TrackerEvent] gerados em
/// [trackerEvents] (consumidos pelo shell, que aciona os alertas).
class MonitoringBloc extends Bloc<MonitoringEvent, MonitoringState> {
  MonitoringBloc({
    GeofenceMonitor? geofenceMonitor,
    OfflineWatchdog? offlineWatchdog,
    Clock clock = const SystemClock(),
    Duration tickInterval = const Duration(seconds: 5),
  }) : this._(geofenceMonitor ?? GeofenceMonitor(), offlineWatchdog ?? OfflineWatchdog(), clock, tickInterval);

  MonitoringBloc._(this._monitor, this._watchdog, this._clock, this._tickInterval)
      : super(MonitoringState(radiusMeters: _monitor.radiusMeters)) {
    on<MonitoringPositionReceived>(_onPosition);
    on<MonitoringRadiusChanged>(_onRadius);
    on<MonitoringRecenterRequested>(_onRecenter);
    on<MonitoringConnectionChanged>(_onConnection);
    on<_Tick>(_onTick);
  }

  final GeofenceMonitor _monitor;
  final OfflineWatchdog _watchdog;
  final Clock _clock;
  final Duration _tickInterval;
  final StreamController<TrackerEvent> _events = StreamController.broadcast();
  Timer? _ticker;
  bool _connected = false;
  String _trackerId = '';

  /// Eventos de negócio gerados (saída/retorno da cerca, sem sinal).
  Stream<TrackerEvent> get trackerEvents => _events.stream;

  void _publish(TrackerEvent? event) {
    if (event != null && !_events.isClosed) _events.add(event);
  }

  void _onPosition(MonitoringPositionReceived event, Emitter<MonitoringState> emit) {
    _trackerId = event.trackerId;
    _watchdog.onPosition(event.position, event.at);
    _publish(_monitor.onPosition(event.position, trackerId: event.trackerId));
    emit(state.next(monitor: _monitor, lastPosition: event.position));
  }

  void _onRadius(MonitoringRadiusChanged event, Emitter<MonitoringState> emit) {
    final radius = event.radiusMeters > 0 ? event.radiusMeters : GeofenceMonitor.defaultRadiusMeters;
    _monitor.radiusMeters = radius;
    emit(state.next(monitor: _monitor));
  }

  void _onRecenter(MonitoringRecenterRequested event, Emitter<MonitoringState> emit) {
    final position = state.lastPosition;
    if (position == null) {
      emit(state.next(monitor: _monitor, notice: 'Ainda não há posição válida para definir o centro'));
      return;
    }
    _monitor.recenter(position);
    emit(state.next(monitor: _monitor, notice: 'Centro da área definido com a posição atual'));
  }

  void _onConnection(MonitoringConnectionChanged event, Emitter<MonitoringState> emit) {
    _connected = event.connected;
    _trackerId = event.trackerId;
    _ticker?.cancel();
    if (event.connected) {
      _monitor.resetAlertState();
      _watchdog.resetAlertState();
      _ticker = Timer.periodic(_tickInterval, (_) => add(const _Tick()));
    }
  }

  void _onTick(_Tick event, Emitter<MonitoringState> emit) {
    _publish(_watchdog.check(now: _clock.now(), connected: _connected, trackerId: _trackerId));
  }

  @override
  Future<void> close() async {
    _ticker?.cancel();
    await _events.close();
    return super.close();
  }
}
