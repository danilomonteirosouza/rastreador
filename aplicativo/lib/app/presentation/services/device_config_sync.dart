import 'dart:async';

import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/core/utils/phone_number.dart';
import 'package:app/app/domain/entities/connection_status.dart';
import 'package:app/app/domain/entities/device_config.dart';
import 'package:app/app/domain/repositories/alert_service.dart';
import 'package:app/app/domain/services/alert_service_registry.dart';
import 'package:app/app/domain/usecases/alerts/publish_device_config.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:app/app/presentation/services/tracker_monitor.dart';

/// Keeps the device alert config (SMS recipient + geofence) up to date on the
/// broker while connected. With a service other than "SMS pelo rastreador",
/// the recipient is sent empty, so the device stops sending SMS.
class DeviceConfigSync {
  DeviceConfigSync({
    required SettingsStore settings,
    required TelemetrySession telemetry,
    required TrackerMonitor monitor,
    required AlertServiceRegistry registry,
    required PublishDeviceConfig publishDeviceConfig,
    required Logger logger,
  })  : _settings = settings,
        _telemetry = telemetry,
        _monitor = monitor,
        _registry = registry,
        _publish = publishDeviceConfig,
        _logger = logger {
    _subscriptions = [
      settings.stream.listen((_) => _sync()),
      telemetry.stream.listen((_) => _sync()),
      monitor.stream.listen((_) => _sync()),
    ];
  }

  final SettingsStore _settings;
  final TelemetrySession _telemetry;
  final TrackerMonitor _monitor;
  final AlertServiceRegistry _registry;
  final PublishDeviceConfig _publish;
  final Logger _logger;
  late final List<StreamSubscription<Object?>> _subscriptions;

  String? _lastTopic;
  DeviceConfig? _lastConfig;

  DeviceConfig _current() {
    final s = _settings.state;
    final smsByDevice = _registry.resolve(s.alertServiceId) is AlertsSentByDevice;
    return DeviceConfig(smsTo: smsByDevice ? PhoneNumber.digits(s.alertPhone) : '', fence: _monitor.state.geofence);
  }

  Future<void> _sync() async {
    if (_telemetry.state.status != ConnectionStatus.connected) {
      _lastConfig = null; // publish again on the next connection
      return;
    }
    final topic = _settings.state.topic;
    final config = _current();
    if (config == _lastConfig && topic == _lastTopic) return;
    _lastConfig = config;
    _lastTopic = topic;
    _logger.info('Publishing device alert config (SMS ${config.smsTo.isEmpty ? 'off' : 'on'}, '
        'fence ${config.fence == null ? 'not set' : '${config.fence!.radiusMeters.round()} m'})');
    await _publish(topic, config);
  }

  Future<void> dispose() async {
    for (final s in _subscriptions) {
      await s.cancel();
    }
  }
}
