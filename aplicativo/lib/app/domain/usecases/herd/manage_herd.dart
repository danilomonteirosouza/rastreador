import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/domain/repositories/herd_repository.dart';

/// Animals and areas saved on the phone.
class LoadHerd {
  const LoadHerd(this._repository);
  final HerdRepository _repository;
  Future<(List<Tracker>, List<Area>, List<Team>)> call() async =>
      (await _repository.trackers(), await _repository.areas(), await _repository.teams());
}

class SaveTracker {
  const SaveTracker(this._repository);
  final HerdRepository _repository;
  Future<void> call(Tracker tracker) => _repository.saveTracker(tracker);
}

class RemoveTracker {
  const RemoveTracker(this._repository);
  final HerdRepository _repository;
  Future<void> call(String id) => _repository.removeTracker(id);
}

class SaveArea {
  const SaveArea(this._repository);
  final HerdRepository _repository;
  Future<void> call(Area area) => _repository.saveArea(area);
}

class RemoveArea {
  const RemoveArea(this._repository);
  final HerdRepository _repository;
  Future<void> call(String id) => _repository.removeArea(id);
}

class SaveTeam {
  const SaveTeam(this._repository);
  final HerdRepository _repository;
  Future<void> call(Team team) => _repository.saveTeam(team);
}

class RemoveTeam {
  const RemoveTeam(this._repository);
  final HerdRepository _repository;
  Future<void> call(String id) => _repository.removeTeam(id);
}
