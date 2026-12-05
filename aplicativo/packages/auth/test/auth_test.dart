import 'dart:convert';

import 'package:bovitrace_auth/bovitrace_auth.dart';
import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:flutter_test/flutter_test.dart';

/// Banco em memória com o mesmo contrato do SQLite.
class _MemoryDataSource implements AuthDataSource {
  final Map<int, StoredUser> users = {};
  int? session;
  int _next = 1;

  @override
  Future<StoredUser?> findByEmail(String email) async =>
      users.values.where((u) => u.email == email).firstOrNull;

  @override
  Future<StoredUser?> findById(int id) async => users[id];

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
    users[id] = StoredUser(
        id: id, name: name, email: email, passwordHash: passwordHash, salt: salt, createdAt: createdAt);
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

void main() {
  group('AuthValidators', () {
    test('e-mail', () {
      expect(AuthValidators.email('a@b.com'), isNull);
      expect(AuthValidators.email('a@b'), isNotNull);
      expect(AuthValidators.email(''), isNotNull);
    });

    test('senha exige 8+ caracteres com letras e números', () {
      expect(AuthValidators.password('abc12345'), isNull);
      expect(AuthValidators.password('abcdefgh'), isNotNull);
      expect(AuthValidators.password('a1'), isNotNull);
    });

    test('força cresce com a complexidade', () {
      expect(AuthValidators.strength('abc'), lessThan(AuthValidators.strength('abc12345')));
      expect(AuthValidators.strength('Abc12345!longa'), 1.0);
    });
  });

  group('Pbkdf2PasswordHasher', () {
    // Vetores de teste PBKDF2-HMAC-SHA256 (P="password", S="salt").
    test('confere com os vetores de referência', () {
      final salt = base64Encode(utf8.encode('salt'));
      expect(Pbkdf2PasswordHasher.derive('password', salt, 1, 32),
          'pbkdf2-sha256\$1\$${_hexToB64('120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b')}');
      expect(Pbkdf2PasswordHasher.derive('password', salt, 2, 32),
          'pbkdf2-sha256\$2\$${_hexToB64('ae4d0c95af6b46d32d0adff928f06dd02a303f8ef3c251dfd6e2d85a95474c43')}');
    });

    test('sal aleatório e verificação', () async {
      const h = Pbkdf2PasswordHasher(iterations: 1000, useIsolate: false);
      final s1 = h.newSalt();
      expect(s1, isNot(h.newSalt()));
      final hash = await h.hash('Senha123', s1);
      expect(await h.verify('Senha123', s1, hash), isTrue);
      expect(await h.verify('senha123', s1, hash), isFalse);
    });
  });

  group('LocalAuthRepository + AuthCubit', () {
    late _MemoryDataSource db;
    late AuthCubit cubit;

    setUp(() {
      db = _MemoryDataSource();
      cubit = AuthCubit(
        repository: LocalAuthRepository(
          dataSource: db,
          hasher: const Pbkdf2PasswordHasher(iterations: 1000, useIsolate: false),
          logger: const SilentLogger(),
        ),
      );
    });

    tearDown(() => cubit.close());

    test('cadastro guarda só o hash, abre sessão e normaliza o e-mail', () async {
      final ok = await cubit.register(
          name: 'Danilo Souza', email: 'Danilo@Exemplo.com ', password: 'Senha123', confirmation: 'Senha123');
      expect(ok, isTrue);
      expect(cubit.state.status, AuthStatus.authenticated);
      expect(cubit.state.user!.initials, 'DS');
      final stored = db.users.values.single;
      expect(stored.email, 'danilo@exemplo.com');
      expect(stored.passwordHash, isNot(contains('Senha123')));
      expect(db.session, stored.id);
    });

    test('e-mail repetido é recusado', () async {
      await cubit.register(name: 'Ana Lima', email: 'a@b.com', password: 'Senha123', confirmation: 'Senha123');
      final ok = await cubit.register(name: 'Ana', email: 'a@b.com', password: 'Senha123', confirmation: 'Senha123');
      expect(ok, isFalse);
      expect(cubit.state.error, contains('Já existe'));
    });

    test('confirmação diferente não grava', () async {
      final ok = await cubit.register(name: 'Ana Lima', email: 'a@b.com', password: 'Senha123', confirmation: 'x');
      expect(ok, isFalse);
      expect(db.users, isEmpty);
    });

    test('login, sessão lembrada e logout', () async {
      await cubit.register(name: 'Ana Lima', email: 'a@b.com', password: 'Senha123', confirmation: 'Senha123');
      await cubit.logout();
      expect(cubit.state.status, AuthStatus.unauthenticated);
      expect(db.session, isNull);

      expect(await cubit.login(email: 'a@b.com', password: 'errada99'), isFalse);
      expect(cubit.state.error, 'E-mail ou senha incorretos');
      expect(await cubit.login(email: 'nao@existe.com', password: 'Senha123'), isFalse);
      expect(cubit.state.error, 'E-mail ou senha incorretos');

      expect(await cubit.login(email: 'A@B.com', password: 'Senha123'), isTrue);
      await cubit.restoreSession();
      expect(cubit.state.status, AuthStatus.authenticated);
      expect(cubit.state.user!.firstName, 'Ana');
    });
  });
}
