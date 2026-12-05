import 'package:path/path.dart' as p;
import 'package:sqflite/sqflite.dart';

import '../domain/auth_data_source.dart';

/// Usuários e sessão em SQLite (arquivo `bovitrace.db` na pasta de dados do app).
///
/// Tabelas:
/// * `users(id, name, email UNIQUE, password_hash, salt, created_at)`
/// * `session(id = 1, user_id, started_at)` – sessão lembrada (uma linha).
class SqfliteAuthDataSource implements AuthDataSource {
  SqfliteAuthDataSource({this.fileName = 'bovitrace.db'});

  final String fileName;
  Database? _db;

  static const _version = 1;

  Future<Database> get _database async {
    final existing = _db;
    if (existing != null) return existing;
    final dir = await getDatabasesPath();
    final db = await openDatabase(
      p.join(dir, fileName),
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

  StoredUser _map(Map<String, Object?> row) => StoredUser(
        id: row['id']! as int,
        name: row['name']! as String,
        email: row['email']! as String,
        passwordHash: row['password_hash']! as String,
        salt: row['salt']! as String,
        createdAt: DateTime.parse(row['created_at']! as String),
      );

  @override
  Future<StoredUser?> findByEmail(String email) async {
    final rows = await (await _database).query('users', where: 'email = ?', whereArgs: [email], limit: 1);
    return rows.isEmpty ? null : _map(rows.first);
  }

  @override
  Future<StoredUser?> findById(int id) async {
    final rows = await (await _database).query('users', where: 'id = ?', whereArgs: [id], limit: 1);
    return rows.isEmpty ? null : _map(rows.first);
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
  Future<void> clearSession() async {
    await (await _database).delete('session');
  }
}
