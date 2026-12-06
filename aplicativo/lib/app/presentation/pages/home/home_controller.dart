import 'dart:async';

import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/presentation/services/alert_dispatcher.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:app/app/presentation/services/tracker_monitor.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

class HomeState extends Equatable {
  const HomeState({this.banner, this.bannerId = 0, this.recenterRequest = 0, this.notice, this.noticeId = 0});

  /// Event shown in the animated banner (`null` hides it).
  final TrackerEvent? banner;
  final int bannerId;

  /// Bumped to ask the map to re-center on the tracker.
  final int recenterRequest;

  /// One-off user message (snackbar).
  final String? notice;
  final int noticeId;

  HomeState copyWith({TrackerEvent? banner, bool clearBanner = false, int? bannerId, int? recenterRequest, String? notice}) =>
      HomeState(
        banner: clearBanner ? null : (banner ?? this.banner),
        bannerId: bannerId ?? this.bannerId,
        recenterRequest: recenterRequest ?? this.recenterRequest,
        notice: notice ?? this.notice,
        noticeId: notice == null ? noticeId : noticeId + 1,
      );

  @override
  List<Object?> get props => [banner, bannerId, recenterRequest, notice, noticeId];
}

/// Home screen logic: banner for tracker events and user notices coming from
/// the app-wide services.
class HomeController extends Cubit<HomeState> {
  HomeController({
    required TrackerMonitor monitor,
    required AlertDispatcher alerts,
    required TelemetrySession telemetry,
  })  : _monitor = monitor,
        super(const HomeState()) {
    var telemetrySeen = telemetry.state.noticeId;
    var monitorSeen = monitor.state.noticeId;
    _subscriptions = [
      monitor.events.listen((e) => emit(state.copyWith(banner: e, bannerId: state.bannerId + 1))),
      alerts.failures.listen(_notify),
      // Only notices raised after this screen opened.
      telemetry.stream.listen((s) {
        if (s.noticeId == telemetrySeen) return;
        telemetrySeen = s.noticeId;
        _notify(s.notice);
      }),
      monitor.stream.listen((s) {
        if (s.noticeId == monitorSeen) return;
        monitorSeen = s.noticeId;
        _notify(s.notice);
      }),
    ];
  }

  final TrackerMonitor _monitor;
  late final List<StreamSubscription<Object?>> _subscriptions;

  void _notify(String? message) {
    if (message != null && !isClosed) emit(state.copyWith(notice: message));
  }

  void dismissBanner() => emit(state.copyWith(clearBanner: true));

  void recenterMap() => emit(state.copyWith(recenterRequest: state.recenterRequest + 1));

  void useTrackerAsGeofenceCenter() => _monitor.recenterOnTracker();

  @override
  Future<void> close() async {
    for (final s in _subscriptions) {
      await s.cancel();
    }
    return super.close();
  }
}
