import 'dart:async';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/alert_recipient.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/entities/broker_config.dart';
import 'package:app/app/domain/entities/connection_status.dart';
import 'package:app/app/domain/usecases/alerts/discover_alert_chat.dart';
import 'package:app/app/domain/usecases/alerts/send_test_alert.dart';
import 'package:app/app/presentation/services/auth_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:app/app/presentation/services/tracker_monitor.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Broker link as shown on this screen.
enum BrokerLinkState { offline, connecting, online }

/// Settings screen actions. Emits the broker link state.
class SettingsController extends Cubit<BrokerLinkState> {
  SettingsController({
    required SettingsStore settings,
    required TelemetrySession telemetry,
    required TrackerMonitor monitor,
    required AuthSession auth,
    required SendTestAlert sendTestAlert,
    required DiscoverAlertChat discoverAlertChat,
  })  : _settings = settings,
        _telemetry = telemetry,
        _monitor = monitor,
        _auth = auth,
        _sendTestAlert = sendTestAlert,
        _discoverAlertChat = discoverAlertChat,
        super(_map(telemetry.state.status)) {
    _subscription = telemetry.stream.listen((s) => emit(_map(s.status)));
  }

  final SettingsStore _settings;
  final TelemetrySession _telemetry;
  final TrackerMonitor _monitor;
  final AuthSession _auth;
  final SendTestAlert _sendTestAlert;
  final DiscoverAlertChat _discoverAlertChat;
  late final StreamSubscription<TelemetryState> _subscription;

  static BrokerLinkState _map(ConnectionStatus s) => switch (s) {
        ConnectionStatus.connected => BrokerLinkState.online,
        ConnectionStatus.connecting => BrokerLinkState.connecting,
        ConnectionStatus.disconnected => BrokerLinkState.offline,
      };

  /// Saves the broker fields and connects (only allowed while offline).
  Future<void> connect(AppSettings draft) async {
    if (state != BrokerLinkState.offline) return;
    final applied = await _settings.apply(draft);
    await _telemetry.connect(BrokerConfig(
      host: applied.brokerHost,
      username: applied.username,
      password: applied.password,
      topic: applied.topic,
    ));
  }

  Future<void> disconnect() => _telemetry.disconnect();

  Future<void> saveRadius(double meters) => _settings.update((s) => s.copyWith(radiusMeters: meters));

  Future<void> selectAlertService(String id) => _settings.update((s) => s.copyWith(alertServiceId: id));

  /// Saves the alert recipient fields (only the ones given).
  Future<void> saveAlertRecipient({String? phone, String? apiKey, String? chatId}) =>
      _settings.update((s) => s.copyWith(alertPhone: phone?.trim(), alertApiKey: apiKey?.trim(), alertChatId: chatId?.trim()));

  /// Sends a test message through the selected alert service.
  Future<Result<void>> sendTestAlert() {
    final s = _settings.state;
    return _sendTestAlert(
      serviceId: s.alertServiceId,
      recipient: AlertRecipient(phone: s.alertPhone, apiKey: s.alertApiKey, chatId: s.alertChatId),
    );
  }

  bool canDiscoverChat(String serviceId) => _discoverAlertChat.supports(serviceId);

  /// Finds and saves the chat id (e.g. Telegram).
  Future<Result<String>> discoverAlertChat() async {
    final result = await _discoverAlertChat(_settings.state.alertServiceId);
    if (result case Success(:final value)) await saveAlertRecipient(chatId: value);
    return result;
  }

  Future<void> selectMap(String id) => _settings.update((s) => s.copyWith(mapProviderId: id));

  void useTrackerAsGeofenceCenter() => _monitor.recenterOnTracker();

  Future<void> logout() async {
    await _telemetry.disconnect();
    await _auth.logout();
  }

  @override
  Future<void> close() async {
    await _subscription.cancel();
    return super.close();
  }
}
