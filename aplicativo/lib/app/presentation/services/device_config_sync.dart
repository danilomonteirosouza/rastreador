import 'dart:async';

import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/core/utils/phone_number.dart';
import 'package:app/app/domain/entities/connection_status.dart';
import 'package:app/app/domain/entities/device_config.dart';
import 'package:app/app/domain/repositories/alert_service.dart';
import 'package:app/app/domain/services/alert_service_registry.dart';
import 'package:app/app/domain/usecases/alerts/publish_device_config.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';

/// Keeps the config of EVERY board up to date on the broker (retained on
/// `<root>/<id>/config`): animal name, area and SMS recipients (the team's
/// phone, or the general one, plus the supervision phones). Only what changed
/// is published; everything is published again on each connection, once the
/// shared register has arrived (so a board never gets a half-built list).
/// Only manager/Admin phones publish. With a service other than "SMS pelo
/// rastreador" the list goes empty, so the boards stop sending SMS.
class DeviceConfigSync {
  DeviceConfigSync({
    required SettingsStore settings,
    required TelemetrySession telemetry,
    required HerdSession herd,
    required AlertServiceRegistry registry,
    required PublishDeviceConfig publishDeviceConfig,
    required Logger logger,
  })  : _settings = settings,
        _telemetry = telemetry,
        _herd = herd,
        _registry = registry,
        _publish = publishDeviceConfig,
        _logger = logger {
    _subscriptions = [
      settings.stream.listen((_) => _sync()),
      telemetry.stream.listen((_) => _sync()),
      herd.stream.listen((_) => _sync()),
    ];
  }

  final SettingsStore _settings;
  final TelemetrySession _telemetry;
  final HerdSession _herd;
  final AlertServiceRegistry _registry;
  final PublishDeviceConfig _publish;
  final Logger _logger;
  late final List<StreamSubscription<Object?>> _subscriptions;

  /// Last config published per board on the current connection.
  final Map<String, DeviceConfig> _published = {};
  String _root = '';

  /// Config every board should have now (also copied to a new server before a switch).
  Map<String, DeviceConfig> currentConfigs() => _current();

  Map<String, DeviceConfig> _current() {
    final s = _settings.state;
    final smsByDevice = _registry.resolve(s.alertServiceId) is AlertsSentByDevice;
    final supervision = [for (final p in _herd.state.supervision) PhoneNumber.digits(p)];
    List<String> smsTo(String teamPhone) {
      if (!smsByDevice) return const [];
      // The team's phone (employee responsible) wins over the general number.
      final phone = PhoneNumber.digits(teamPhone);
      return DeviceConfig.recipients(main: phone.isNotEmpty ? phone : PhoneNumber.digits(s.alertPhone), supervision: supervision);
    }

    return {
      for (final t in _herd.state.trackers)
        t.id: DeviceConfig(
          name: t.tracker.name,
          area: t.area?.name ?? '',
          smsTo: smsTo(t.team?.phone ?? ''),
          fence: t.area?.geofence,
        ),
    };
  }

  Future<void> _sync() async {
    if (_telemetry.state.status != ConnectionStatus.connected || !_herd.state.loaded || !_herd.state.registrySynced) {
      _published.clear(); // publish everything again on the next connection
      return;
    }
    if (!_settings.state.canManage) return; // employees never change the boards
    final root = _telemetry.state.topic;
    if (root != _root) {
      _published.clear();
      _root = root;
    }
    final current = _current();
    for (final entry in current.entries) {
      if (_published[entry.key] == entry.value) continue;
      _published[entry.key] = entry.value;
      _logger.info('Publishing config of ${entry.key} (${entry.value.name})');
      await _publish(root, entry.key, entry.value);
    }
    for (final removed in _published.keys.where((id) => !current.containsKey(id)).toList()) {
      _published.remove(removed);
      _logger.info('Clearing config of removed board $removed');
      await _publish.clear(root, removed);
    }
  }

  Future<void> dispose() async {
    for (final s in _subscriptions) {
      await s.cancel();
    }
  }
}
