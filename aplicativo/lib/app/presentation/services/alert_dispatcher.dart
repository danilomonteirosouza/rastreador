import 'dart:async';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/alert_recipient.dart';
import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/domain/usecases/alerts/notify_tracker_event.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/services/tracker_monitor.dart';

/// Sends every tracker event through the selected alert service, for the whole app.
/// Delivery problems are published on [failures] for screens to display.
class AlertDispatcher {
  AlertDispatcher({
    required TrackerMonitor monitor,
    required SettingsStore settings,
    required NotifyTrackerEvent notifyTrackerEvent,
  })  : _settings = settings,
        _notify = notifyTrackerEvent {
    _subscription = monitor.events.listen(_dispatch);
  }

  final SettingsStore _settings;
  final NotifyTrackerEvent _notify;
  final StreamController<String> _failures = StreamController.broadcast();
  late final StreamSubscription<TrackerEvent> _subscription;

  /// User-facing messages of failed deliveries.
  Stream<String> get failures => _failures.stream;

  Future<void> _dispatch(TrackerEvent event) async {
    final s = _settings.state;
    final result = await _notify(
      event,
      serviceId: s.alertServiceId,
      recipient: AlertRecipient(phone: s.alertPhone, apiKey: s.alertApiKey, chatId: s.alertChatId),
    );
    if (result case Failure(:final message)) {
      if (!_failures.isClosed) _failures.add(message);
    }
  }

  Future<void> dispose() async {
    await _subscription.cancel();
    await _failures.close();
  }
}
