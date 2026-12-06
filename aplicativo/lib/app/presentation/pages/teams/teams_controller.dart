import 'dart:math';

import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Teams: an employee and the phone that receives the alerts of its animals.
class TeamsController extends Cubit<int> {
  TeamsController({required HerdSession herd})
      : _herd = herd,
        super(0);

  final HerdSession _herd;

  static String newId() => 'e${DateTime.now().millisecondsSinceEpoch.toRadixString(36)}${Random().nextInt(999)}';

  Future<void> save(Team team) => _herd.saveTeam(team);
  Future<void> remove(String id) => _herd.removeTeam(id);

  int countOf(String teamId) => _herd.state.trackers.where((t) => t.tracker.teamId == teamId).length;

  /// Every animal of [areaId] goes to [teamId].
  Future<void> assignArea(String teamId, String areaId) =>
      _herd.assignTeam(_herd.state.trackers.where((t) => t.tracker.areaId == areaId).map((t) => t.id), teamId);

  /// The next [count] animals without a team go to [teamId] (by name).
  Future<void> assignNext(String teamId, int count) => _herd.assignTeam(
        _herd.state.trackers.where((t) => t.tracker.teamId == null).take(count).map((t) => t.id),
        teamId,
      );
}
