import 'package:app/app/data/datasources/local/herd_local_datasource.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/domain/repositories/herd_repository.dart';

/// Herd stored on the phone (SQLite).
class SqliteHerdRepository implements HerdRepository {
  SqliteHerdRepository(this._source);

  final HerdLocalDataSource _source;

  @override
  Future<List<Tracker>> trackers() async => [
        for (final r in await _source.trackerRows())
          Tracker(
            id: r['id']! as String,
            name: r['name']! as String,
            colorIndex: r['color']! as int,
            areaId: r['area_id'] as String?,
            teamId: r['team_id'] as String?,
            createdAt: DateTime.fromMillisecondsSinceEpoch(r['created_at']! as int),
          ),
      ];

  @override
  Future<void> saveTracker(Tracker t) => _source.upsertTracker({
        'id': t.id,
        'name': t.name,
        'color': t.colorIndex,
        'area_id': t.areaId,
        'team_id': t.teamId,
        'created_at': t.createdAt.millisecondsSinceEpoch,
      });

  @override
  Future<void> removeTracker(String id) => _source.deleteTracker(id);

  @override
  Future<List<Area>> areas() async => [
        for (final r in await _source.areaRows())
          Area(
            id: r['id']! as String,
            name: r['name']! as String,
            center: GeoPoint((r['lat']! as num).toDouble(), (r['lng']! as num).toDouble()),
            radiusMeters: (r['radius_m']! as num).toDouble(),
          ),
      ];

  @override
  Future<void> saveArea(Area a) => _source.upsertArea({
        'id': a.id,
        'name': a.name,
        'lat': a.center.latitude,
        'lng': a.center.longitude,
        'radius_m': a.radiusMeters,
      });

  @override
  Future<void> removeArea(String id) => _source.deleteArea(id);

  @override
  Future<List<Team>> teams() async => [
        for (final r in await _source.teamRows())
          Team(
            id: r['id']! as String,
            name: r['name']! as String,
            responsible: r['responsible']! as String,
            phone: r['phone']! as String,
          ),
      ];

  @override
  Future<void> saveTeam(Team t) =>
      _source.upsertTeam({'id': t.id, 'name': t.name, 'responsible': t.responsible, 'phone': t.phone});

  @override
  Future<void> removeTeam(String id) => _source.deleteTeam(id);
}
