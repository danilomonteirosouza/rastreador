import 'package:app/app/domain/entities/herd.dart';

/// Animals and areas registered on this phone.
abstract interface class HerdRepository {
  Future<List<Tracker>> trackers();
  Future<void> saveTracker(Tracker tracker);
  Future<void> removeTracker(String id);

  Future<List<Area>> areas();
  Future<void> saveArea(Area area);

  /// Removes the area; animals in it are left without an area.
  Future<void> removeArea(String id);

  Future<List<Team>> teams();
  Future<void> saveTeam(Team team);

  /// Removes the team; its animals are left without a team.
  Future<void> removeTeam(String id);
}
