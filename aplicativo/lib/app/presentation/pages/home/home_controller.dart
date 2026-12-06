import 'dart:async';

import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/presentation/services/alert_dispatcher.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

class HomeState extends Equatable {
  const HomeState({
    this.banner,
    this.bannerId = 0,
    this.selectedId,
    this.focus,
    this.focusRequest = 0,
    this.fitRequest = 0,
    this.notice,
    this.noticeId = 0,
  });

  /// Event shown in the animated banner (`null` hides it).
  final TrackerEvent? banner;
  final int bannerId;

  /// Animal highlighted on the map.
  final String? selectedId;

  /// Where the map flies to when [focusRequest] changes.
  final GeoPoint? focus;
  final int focusRequest;

  /// Bumped to fit the whole herd on the screen.
  final int fitRequest;

  final String? notice;
  final int noticeId;

  HomeState copyWith({
    TrackerEvent? banner,
    bool clearBanner = false,
    int? bannerId,
    String? selectedId,
    GeoPoint? focus,
    int? focusRequest,
    int? fitRequest,
    String? notice,
  }) =>
      HomeState(
        banner: clearBanner ? null : (banner ?? this.banner),
        bannerId: bannerId ?? this.bannerId,
        selectedId: selectedId ?? this.selectedId,
        focus: focus ?? this.focus,
        focusRequest: focusRequest ?? this.focusRequest,
        fitRequest: fitRequest ?? this.fitRequest,
        notice: notice ?? this.notice,
        noticeId: notice == null ? noticeId : noticeId + 1,
      );

  @override
  List<Object?> get props => [banner, bannerId, selectedId, focus, focusRequest, fitRequest, notice, noticeId];
}

/// Map screen logic: banner for herd events, selection/focus on the map and
/// the notices of the app-wide services.
class HomeController extends Cubit<HomeState> {
  HomeController({required HerdSession herd, required AlertDispatcher alerts, required TelemetrySession telemetry})
      : _herd = herd,
        super(const HomeState()) {
    var telemetrySeen = telemetry.state.noticeId;
    var herdSeen = herd.state.noticeId;
    _subscriptions = [
      herd.events.listen((e) => emit(state.copyWith(banner: e, bannerId: state.bannerId + 1))),
      alerts.failures.listen(_notify),
      // Only notices raised after this screen opened.
      telemetry.stream.listen((s) {
        if (s.noticeId == telemetrySeen) return;
        telemetrySeen = s.noticeId;
        _notify(s.notice);
      }),
      herd.stream.listen((s) {
        if (s.noticeId == herdSeen) return;
        herdSeen = s.noticeId;
        _notify(s.notice);
      }),
    ];
  }

  final HerdSession _herd;
  late final List<StreamSubscription<Object?>> _subscriptions;

  void _notify(String? message) {
    if (message != null && !isClosed) emit(state.copyWith(notice: message));
  }

  void dismissBanner() => emit(state.copyWith(clearBanner: true));

  void fitHerd() => emit(state.copyWith(fitRequest: state.fitRequest + 1));

  /// Highlights an animal and flies to it.
  void focusOn(String trackerId) {
    final position = _herd.state.byId(trackerId)?.live.position;
    emit(state.copyWith(
      selectedId: trackerId,
      focus: position,
      focusRequest: position == null ? null : state.focusRequest + 1,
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
