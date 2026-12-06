import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/core/time/clock.dart';
import 'package:app/app/data/datasources/local/auth_local_datasource.dart';
import 'package:app/app/domain/entities/user.dart';
import 'package:app/app/domain/repositories/auth_repository.dart';
import 'package:app/app/domain/repositories/password_hasher.dart';

/// Local authentication: checks the password against the stored hash and keeps the session.
class LocalAuthRepository implements AuthRepository {
  LocalAuthRepository({
    required AuthLocalDataSource dataSource,
    required PasswordHasher hasher,
    required Logger logger,
    Clock clock = const SystemClock(),
  })  : _db = dataSource,
        _hasher = hasher,
        _logger = logger,
        _clock = clock;

  final AuthLocalDataSource _db;
  final PasswordHasher _hasher;
  final Logger _logger;
  final Clock _clock;

  @override
  Future<Result<User>> register({required String name, required String email, required String password}) async {
    try {
      if (await _db.findByEmail(email) != null) return const Failure('Já existe uma conta com este e-mail');
      final salt = _hasher.newSalt();
      final hash = await _hasher.hash(password, salt);
      final now = _clock.now();
      final id = await _db.insertUser(name: name, email: email, passwordHash: hash, salt: salt, createdAt: now);
      await _db.saveSession(id);
      _logger.info('Account created (id $id)');
      return Success(User(id: id, name: name, email: email, createdAt: now));
    } on DuplicateEmailException {
      return const Failure('Já existe uma conta com este e-mail');
    } catch (e, s) {
      _logger.error('Failed to create account', e, s);
      return Failure('Não foi possível criar a conta', e);
    }
  }

  @override
  Future<Result<User>> login({required String email, required String password}) async {
    try {
      final stored = await _db.findByEmail(email);
      // Same message for unknown e-mail and wrong password (does not reveal accounts).
      if (stored == null || !await _hasher.verify(password, stored.salt, stored.passwordHash)) {
        return const Failure('E-mail ou senha incorretos');
      }
      await _db.saveSession(stored.id);
      _logger.info('Signed in (id ${stored.id})');
      return Success(stored.toEntity());
    } catch (e, s) {
      _logger.error('Sign-in failed', e, s);
      return Failure('Não foi possível entrar', e);
    }
  }

  @override
  Future<User?> currentUser() async {
    final id = await _db.sessionUserId();
    if (id == null) return null;
    return (await _db.findById(id))?.toEntity();
  }

  @override
  Future<void> logout() => _db.clearSession();
}
