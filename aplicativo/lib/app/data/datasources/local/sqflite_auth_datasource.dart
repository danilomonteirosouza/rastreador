import 'package:app/app/core/constants/storage_keys.dart';
import 'package:app/app/data/datasources/local/auth_local_datasource.dart';
import 'package:app/app/data/models/user_model.dart';
import 'package:path/path.dart' as p;
import 'package:sqflite/sqflite.dart';

/// Users and session in SQLite (`bovitrace.db` in the app data folder).
///
/// Tables:
/// * `users(id, name, email UNIQUE, password_hash, salt, created_at)`
/// * `session(id = 1, user_id, started_at)` – remembered session (single row).
class SqfliteAuthDataSource implements AuthLocalDataSource {
  SqfliteAuthDataSource({this.fileName = StorageKeys.databaseFile});

  final String fileName;
  Database? _db;

  static const _version = 1;

  Future<Database> get _database async {
    final existing = _db;
    if (existing != null) return existing;
    final db = await openDatabase(
      p.join(await getDatabasesPath(), fileName),
      version: _version,
      onConfigure: (db) => db.execute('PRAGMA foreign_keys = ON'),
      onCreate: (db, _) async {
        await db.execute('''
          CREATE TABLE users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            email TEXT NOT NULL UNIQUE,
            password_hash TEXT NOT NULL,
            salt TEXT NOT NULL,
            created_at TEXT NOT NULL
          )''');
        await db.execute('''
          CREATE TABLE session (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            started_at TEXT NOT NULL
          )''');
      },
    );
    _db = db;
    return db;
  }

  @override
  Future<UserModel?> findByEmail(String email) async {
    final rows = await (await _database).query('users', where: 'email = ?', whereArgs: [email], limit: 1);
    return rows.isEmpty ? null : UserModel.fromRow(rows.first);
  }

  @override
  Future<UserModel?> findById(int id) async {
    final rows = await (await _database).query('users', where: 'id = ?', whereArgs: [id], limit: 1);
    return rows.isEmpty ? null : UserModel.fromRow(rows.first);
  }

  @override
  Future<int> insertUser({
    required String name,
    required String email,
    required String passwordHash,
    required String salt,
    required DateTime createdAt,
  }) async {
    try {
      return await (await _database).insert('users', {
        'name': name,
        'email': email,
        'password_hash': passwordHash,
        'salt': salt,
        'created_at': createdAt.toIso8601String(),
      });
    } on DatabaseException catch (e) {
      if (e.isUniqueConstraintError()) throw const DuplicateEmailException();
      rethrow;
    }
  }

  @override
  Future<int?> sessionUserId() async {
    final rows = await (await _database).query('session', where: 'id = 1', limit: 1);
    return rows.isEmpty ? null : rows.first['user_id'] as int?;
  }

  @override
  Future<void> saveSession(int userId) async {
    await (await _database).insert(
      'session',
      {'id': 1, 'user_id': userId, 'started_at': DateTime.now().toIso8601String()},
      conflictAlgorithm: ConflictAlgorithm.replace,
    );
  }

  @override
  Future<void> clearSession() async => (await _database).delete('session');
}
