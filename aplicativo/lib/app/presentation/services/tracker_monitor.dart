import 'dart:async';

import 'package:app/app/core/constants/app_constants.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/geofence.dart';
import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/domain/services/geofence_monitor.dart';
import 'package:app/app/domain/usecases/monitoring/check_tracker_silence.dart';
import 'package:app/app/domain/usecases/monitoring/configure_geofence.dart';
import 'package:app/app/domain/usecases/monitoring/evaluate_position.dart';
import 'package:app/app/domain/usecases/monitoring/recenter_geofence.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

class MonitoringState extends Equatable {
  const MonitoringState({required this.radiusMeters, this.geofence, this.lastCheck, this.notice, this.noticeId = 0});

  final double radiusMeters;
  final Geofence? geofence;
  final GeofenceCheck? lastCheck;
  final String? notice;
  final int noticeId;

  GeoPoint? get center => geofence?.center;
  bool get breached => lastCheck != null && !lastCheck!.inside;

  @override
  List<Object?> get props => [radiusMeters, geofence, lastCheck, notice, noticeId];
}

/// Runs the monitoring rules for the whole app (independent of any screen):
/// geofence on every position and the periodic offline check. Raised business
/// events are published on [events].
class TrackerMonitor extends Cubit<MonitoringState> {
  TrackerMonitor({
    required TelemetrySession telemetry,
    required SettingsStore settings,
    required GeofenceMonitor geofence,
    required EvaluatePosition evaluatePosition,
    required CheckTrackerSilence checkTrackerSilence,
    required RecenterGeofence recenterGeofence,
    required SetGeofenceRadius setGeofenceRadius,
    required ResetMonitoringAlerts resetAlerts,
    Duration tick = AppConstants.monitorTick,
  })  : _telemetry = telemetry,
        _geofence = geofence,
        _evaluate = evaluatePosition,
        _checkSilence = checkTrackerSilence,
        _recenter = recenterGeofence,
        _setRadius = setGeofenceRadius,
        _resetAlerts = resetAlerts,
        super(MonitoringState(radiusMeters: geofence.radiusMeters)) {
    _setRadius(settings.state.radiusMeters);
    _emitState();
    _subscriptions = [
      telemetry.stream.listen(_onTelemetry),
      settings.stream.listen(_onSettings),
    ];
    _ticker = Timer.periodic(tick, (_) => _onTick());
  }

  final TelemetrySession _telemetry;
  final GeofenceMonitor _geofence;
  final EvaluatePosition _evaluate;
  final CheckTrackerSilence _checkSilence;
  final RecenterGeofence _recenter;
  final SetGeofenceRadius _setRadius;
  final ResetMonitoringAlerts _resetAlerts;
  final StreamController<TrackerEvent> _events = StreamController.broadcast();
  late final List<StreamSubscription<Object?>> _subscriptions;
  late final Timer _ticker;
  TelemetryState _last = const TelemetryState();

  /// Business events (left/returned geofence, tracker offline).
  Stream<TrackerEvent> get events => _events.stream;

  void _emitState({String? notice}) {
    if (isClosed) return;
    emit(MonitoringState(
      radiusMeters: _geofence.radiusMeters,
      geofence: _geofence.geofence,
      lastCheck: _geofence.lastCheck,
      notice: notice ?? state.notice,
      noticeId: notice == null ? state.noticeId : state.noticeId + 1,
    ));
  }

  void _publish(TrackerEvent? event) {
    if (event != null && !_events.isClosed) _events.add(event);
  }

  void _onTelemetry(TelemetryState s) {
    if (s.status.isConnected && !_last.status.isConnected) _resetAlerts();
    final position = s.lastPosition;
    if (position != null && s.lastPositionAt != null && s.lastPositionAt != _last.lastPositionAt) {
      _publish(_evaluate(position, trackerId: s.topic, at: s.lastPositionAt!));
      _emitState();
    }
    _last = s;
  }

  void _onSettings(AppSettings s) {
    if (s.radiusMeters == _geofence.radiusMeters) return;
    _setRadius(s.radiusMeters);
    _emitState();
  }

  void _onTick() {
    if (isClosed) return;
    _publish(_checkSilence(connected: _telemetry.state.status.isConnected, trackerId: _telemetry.state.topic));
  }

  /// Uses the latest received position as the geofence center.
  void recenterOnTracker() {
    final position = _telemetry.state.lastPosition;
    if (position == null) {
      _emitState(notice: 'Ainda não há posição válida para definir o centro');
      return;
    }
    _recenter(position);
    _emitState(notice: 'Centro da área definido com a posição atual');
  }

  @override
  Future<void> close() async {
    _ticker.cancel();
    for (final s in _subscriptions) {
      await s.cancel();
    }
    await _events.close();
    return super.close();
  }
}
