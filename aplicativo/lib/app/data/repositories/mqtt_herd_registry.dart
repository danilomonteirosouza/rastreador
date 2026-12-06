import 'dart:async';
import 'dart:convert';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/data/models/herd_json.dart';
import 'package:app/app/data/repositories/mqtt_telemetry_repository.dart';
import 'package:app/app/domain/entities/device_message.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/domain/repositories/herd_registry.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';

/// Shared register on the MQTT broker itself (default): every record is a
/// retained message on `<root>/_registro/{animais,areas,equipes,usuarios}/<id>`
/// (supervision phones on `<root>/_registro/ajustes/supervisao`), so
/// every phone that connects receives the whole register.
class MqttHerdRegistry implements HerdRegistry {
  MqttHerdRegistry({required TelemetryRepository telemetry, required String Function() root})
      : _telemetry = telemetry,
        _root = root;

  final TelemetryRepository _telemetry;
  final String Function() _root;

  static const animals = 'animais', areas = 'areas', teams = 'equipes', users = 'usuarios', settings = 'ajustes';

  @override
  Stream<RegistryChange> get changes => _telemetry.registryRecords.map(decode).where((c) => c != null).cast();

  static RegistryChange? decode(RegistryRecord r) {
    Map<String, dynamic>? json;
    if (r.json.trim().isNotEmpty) {
      try {
        final v = jsonDecode(r.json);
        if (v is Map<String, dynamic>) json = v;
      } on FormatException {
        return null;
      }
    }
    return switch (r.kind) {
      animals => TrackerChanged(r.id, json == null ? null : HerdJson.trackerFrom(json)),
      areas => AreaChanged(r.id, json == null ? null : HerdJson.areaFrom(json)),
      teams => TeamChanged(r.id, json == null ? null : HerdJson.teamFrom(json)),
      users => UserChanged(r.id, json == null ? null : HerdJson.userFrom(json)),
      settings when r.id == SupervisionChanged.supervisionId => SupervisionChanged(HerdJson.supervisionFrom(json)),
      _ => null,
    };
  }

  @override
  Future<void> start() async {} // retained records arrive on every connection

  String _topic(String kind, String id) => '${_root()}/${MqttTelemetryRepository.registryFolder}/$kind/$id';

  Future<Result<void>> _put(String kind, String id, Map<String, Object?> json) =>
      _telemetry.publish(_topic(kind, id), jsonEncode(json), retain: true);

  Future<Result<void>> _remove(String kind, String id) => _telemetry.publish(_topic(kind, id), '', retain: true);

  @override
  Future<Result<void>> putTracker(Tracker t) => _put(animals, t.id, HerdJson.tracker(t));
  @override
  Future<Result<void>> removeTracker(String id) => _remove(animals, id);
  @override
  Future<Result<void>> putArea(Area a) => _put(areas, a.id, HerdJson.area(a));
  @override
  Future<Result<void>> removeArea(String id) => _remove(areas, id);
  @override
  Future<Result<void>> putTeam(Team t) => _put(teams, t.id, HerdJson.team(t));
  @override
  Future<Result<void>> removeTeam(String id) => _remove(teams, id);
  @override
  Future<Result<void>> putUser(UserAccess u) => _put(users, u.id, HerdJson.user(u));
  @override
  Future<Result<void>> removeUser(String id) => _remove(users, id);
  @override
  Future<Result<void>> putSupervision(List<String> phones) =>
      _put(settings, SupervisionChanged.supervisionId, HerdJson.supervision(phones));
}
