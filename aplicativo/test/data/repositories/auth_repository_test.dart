import 'dart:convert';

import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/data/datasources/local/auth_local_datasource.dart';
import 'package:app/app/data/models/user_model.dart';
import 'package:app/app/data/repositories/local_auth_repository.dart';
import 'package:app/app/data/services/pbkdf2_password_hasher.dart';
import 'package:app/app/domain/usecases/auth/login_user.dart';
import 'package:app/app/domain/usecases/auth/logout_user.dart';
import 'package:app/app/domain/usecases/auth/register_user.dart';
import 'package:app/app/domain/usecases/auth/restore_session.dart';
import 'package:app/app/presentation/services/auth_session.dart';
import 'package:flutter_test/flutter_test.dart';

/// In-memory database with the same contract as SQLite.
class MemoryAuthDataSource implements AuthLocalDataSource {
  final Map<int, UserModel> users = {};
  int? session;
  int _next = 1;

  @override
  Future<UserModel?> findByEmail(String email) async => users.values.where((u) => u.email == email).firstOrNull;

  @override
  Future<UserModel?> findById(int id) async => users[id];

  @override
  Future<int> insertUser({
    required String name,
    required String email,
    required String passwordHash,
    required String salt,
    required DateTime createdAt,
  }) async {
    if (users.values.any((u) => u.email == email)) throw const DuplicateEmailException();
    final id = _next++;
    users[id] = UserModel(id: id, name: name, email: email, passwordHash: passwordHash, salt: salt, createdAt: createdAt);
    return id;
  }

  @override
  Future<int?> sessionUserId() async => session;

  @override
  Future<void> saveSession(int userId) async => session = userId;

  @override
  Future<void> clearSession() async => session = null;
}

String _hexToB64(String hex) =>
    base64Encode([for (var i = 0; i < hex.length; i += 2) int.parse(hex.substring(i, i + 2), radix: 16)]);

AuthSession buildSession(MemoryAuthDataSource db) {
  final repo = LocalAuthRepository(
    dataSource: db,
    hasher: const Pbkdf2PasswordHasher(iterations: 1000, useIsolate: false),
    logger: const SilentLogger(),
  );
  return AuthSession(
    restoreSession: RestoreSession(repo),
    loginUser: LoginUser(repo),
    registerUser: RegisterUser(repo),
    logoutUser: LogoutUser(repo),
  );
}

void main() {
  group('Pbkdf2PasswordHasher', () {
    test('matches the PBKDF2-HMAC-SHA256 reference vectors', () {
      final salt = base64Encode(utf8.encode('salt'));
      expect(Pbkdf2PasswordHasher.derive('password', salt, 1, 32),
          'pbkdf2-sha256\$1\$${_hexToB64('120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b')}');
      expect(Pbkdf2PasswordHasher.derive('password', salt, 2, 32),
          'pbkdf2-sha256\$2\$${_hexToB64('ae4d0c95af6b46d32d0adff928f06dd02a303f8ef3c251dfd6e2d85a95474c43')}');
    });

    test('random salt and verification', () async {
      const h = Pbkdf2PasswordHasher(iterations: 1000, useIsolate: false);
      final salt = h.newSalt();
      expect(salt, isNot(h.newSalt()));
      final hash = await h.hash('Senha123', salt);
      expect(await h.verify('Senha123', salt, hash), isTrue);
      expect(await h.verify('senha123', salt, hash), isFalse);
    });
  });

  group('local authentication (repository + use cases + session)', () {
    late MemoryAuthDataSource db;
    late AuthSession auth;

    setUp(() {
      db = MemoryAuthDataSource();
      auth = buildSession(db);
    });

    tearDown(() => auth.close());

    test('register stores only the hash, opens the session and normalizes the e-mail', () async {
      final r = await auth.register(
          name: 'Danilo Souza', email: 'Danilo@Exemplo.com ', password: 'Senha123', confirmation: 'Senha123');
      expect(r.isSuccess, isTrue);
      expect(auth.state.user!.initials, 'DS');
      final stored = db.users.values.single;
      expect(stored.email, 'danilo@exemplo.com');
      expect(stored.passwordHash, isNot(contains('Senha123')));
      expect(db.session, stored.id);
    });

    test('duplicated e-mail and wrong confirmation are rejected', () async {
      await auth.register(name: 'Ana Lima', email: 'a@b.com', password: 'Senha123', confirmation: 'Senha123');
      expect((await auth.register(name: 'Ana', email: 'a@b.com', password: 'Senha123', confirmation: 'Senha123')).isSuccess,
          isFalse);
      expect((await auth.register(name: 'Bia Lima', email: 'c@d.com', password: 'Senha123', confirmation: 'x')).isSuccess,
          isFalse);
      expect(db.users.length, 1);
    });

    test('login, remembered session and logout', () async {
      await auth.register(name: 'Ana Lima', email: 'a@b.com', password: 'Senha123', confirmation: 'Senha123');
      await auth.logout();
      expect(auth.state.status, AuthStatus.unauthenticated);
      expect((await auth.login(email: 'a@b.com', password: 'errada99')).isSuccess, isFalse);
      expect((await auth.login(email: 'A@B.com', password: 'Senha123')).isSuccess, isTrue);
      await auth.restore();
      expect(auth.state.isAuthenticated, isTrue);
      expect(auth.state.user!.firstName, 'Ana');
    });
  });
}
