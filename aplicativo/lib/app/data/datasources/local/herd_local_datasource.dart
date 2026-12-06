import 'package:app/app/core/constants/app_constants.dart';
import 'package:path/path.dart' as p;
import 'package:sqflite/sqflite.dart';

/// Rows of the herd tables (animals and areas).
abstract interface class HerdLocalDataSource {
  Future<List<Map<String, Object?>>> trackerRows();
  Future<void> upsertTracker(Map<String, Object?> row);
  Future<void> deleteTracker(String id);
  Future<List<Map<String, Object?>>> areaRows();
  Future<void> upsertArea(Map<String, Object?> row);
  Future<void> deleteArea(String id);
  Future<List<Map<String, Object?>>> teamRows();
  Future<void> upsertTeam(Map<String, Object?> row);
  Future<void> deleteTeam(String id);
}

/// SQLite storage (bovitrace_herd.db), separate from the accounts database.
class SqfliteHerdDataSource implements HerdLocalDataSource {
  SqfliteHerdDataSource({this.fileName = AppConstants.herdDatabaseFile});

  final String fileName;
  Database? _db;

  Future<Database> _open() async {
    final existing = _db;
    if (existing != null) return existing;
    final db = await openDatabase(
      p.join(await getDatabasesPath(), fileName),
      version: 1,
      onConfigure: (db) => db.execute('PRAGMA foreign_keys = ON'),
      onCreate: (db, _) async {
        await db.execute('''
          CREATE TABLE areas(
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            lat REAL NOT NULL,
            lng REAL NOT NULL,
            radius_m REAL NOT NULL
          )''');
        await db.execute('''
          CREATE TABLE teams(
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            responsible TEXT NOT NULL DEFAULT '',
            phone TEXT NOT NULL DEFAULT ''
          )''');
        await db.execute('''
          CREATE TABLE trackers(
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            color INTEGER NOT NULL,
            area_id TEXT REFERENCES areas(id) ON DELETE SET NULL,
            team_id TEXT REFERENCES teams(id) ON DELETE SET NULL,
            created_at INTEGER NOT NULL
          )''');
      },
    );
    return _db = db;
  }

  @override
  Future<List<Map<String, Object?>>> trackerRows() async => (await _open()).query('trackers', orderBy: 'name');

  @override
  Future<void> upsertTracker(Map<String, Object?> row) async =>
      (await _open()).insert('trackers', row, conflictAlgorithm: ConflictAlgorithm.replace);

  @override
  Future<void> deleteTracker(String id) async => (await _open()).delete('trackers', where: 'id = ?', whereArgs: [id]);

  @override
  Future<List<Map<String, Object?>>> areaRows() async => (await _open()).query('areas', orderBy: 'name');

  @override
  Future<void> upsertArea(Map<String, Object?> row) async =>
      (await _open()).insert('areas', row, conflictAlgorithm: ConflictAlgorithm.replace);

  @override
  Future<void> deleteArea(String id) async {
    final db = await _open();
    await db.update('trackers', {'area_id': null}, where: 'area_id = ?', whereArgs: [id]);
    await db.delete('areas', where: 'id = ?', whereArgs: [id]);
  }

  @override
  Future<List<Map<String, Object?>>> teamRows() async => (await _open()).query('teams', orderBy: 'name');

  @override
  Future<void> upsertTeam(Map<String, Object?> row) async =>
      (await _open()).insert('teams', row, conflictAlgorithm: ConflictAlgorithm.replace);

  @override
  Future<void> deleteTeam(String id) async {
    final db = await _open();
    await db.update('trackers', {'team_id': null}, where: 'team_id = ?', whereArgs: [id]);
    await db.delete('teams', where: 'id = ?', whereArgs: [id]);
  }
}
