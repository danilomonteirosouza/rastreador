import 'package:app/app/core/time/clock.dart';
import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/domain/services/offline_watchdog.dart';

/// Periodic check: has the tracker been silent for too long?
class CheckTrackerSilence {
  const CheckTrackerSilence(this._watchdog, this._clock);

  final OfflineWatchdog _watchdog;
  final Clock _clock;

  TrackerOffline? call({required bool connected, required String trackerId}) =>
      _watchdog.check(now: _clock.now(), connected: connected, trackerId: trackerId);
}
