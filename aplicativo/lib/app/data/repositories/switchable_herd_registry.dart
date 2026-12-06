import 'dart:async';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/data/repositories/cloud_herd_registry.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/domain/repositories/herd_registry.dart';

/// Uses the MQTT register (default) or the cloud one, as chosen in Ajustes.
class SwitchableHerdRegistry implements HerdRegistry {
  SwitchableHerdRegistry({required HerdRegistry mqtt, required CloudHerdRegistry cloud, required bool Function() useCloud})
      : _mqtt = mqtt,
        _cloud = cloud,
        _useCloud = useCloud {
    _subs = [
      _mqtt.changes.listen((c) {
        if (!_useCloud()) _changes.add(c);
      }),
      _cloud.changes.listen((c) {
        if (_useCloud()) _changes.add(c);
      }),
    ];
  }

  final HerdRegistry _mqtt;
  final CloudHerdRegistry _cloud;
  final bool Function() _useCloud;
  final StreamController<RegistryChange> _changes = StreamController.broadcast();
  late final List<StreamSubscription<RegistryChange>> _subs;

  HerdRegistry get _active => _useCloud() ? _cloud : _mqtt;

  @override
  Stream<RegistryChange> get changes => _changes.stream;

  /// (Re)starts the active register (call again after switching in Ajustes).
  @override
  Future<void> start() async {
    if (_useCloud()) {
      await _cloud.start();
    } else {
      _cloud.stop();
      await _mqtt.start();
    }
  }

  @override
  Future<Result<void>> putTracker(Tracker t) => _active.putTracker(t);
  @override
  Future<Result<void>> removeTracker(String id) => _active.removeTracker(id);
  @override
  Future<Result<void>> putArea(Area a) => _active.putArea(a);
  @override
  Future<Result<void>> removeArea(String id) => _active.removeArea(id);
  @override
  Future<Result<void>> putTeam(Team t) => _active.putTeam(t);
  @override
  Future<Result<void>> removeTeam(String id) => _active.removeTeam(id);
  @override
  Future<Result<void>> putUser(UserAccess u) => _active.putUser(u);
  @override
  Future<Result<void>> removeUser(String id) => _active.removeUser(id);
  @override
  Future<Result<void>> putSupervision(List<String> phones) => _active.putSupervision(phones);

  Future<void> dispose() async {
    for (final s in _subs) {
      await s.cancel();
    }
  }
}
