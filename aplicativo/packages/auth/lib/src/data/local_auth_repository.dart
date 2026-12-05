import 'package:bovitrace_core/bovitrace_core.dart';

import '../domain/auth_data_source.dart';
import '../domain/auth_repository.dart';
import '../domain/password_hasher.dart';
import '../domain/user.dart';

/// Autenticação local: valida a senha pelo hash salvo e mantém a sessão.
class LocalAuthRepository implements AuthRepository {
  LocalAuthRepository({
    required AuthDataSource dataSource,
    required PasswordHasher hasher,
    required Logger logger,
    Clock clock = const SystemClock(),
  })  : _db = dataSource,
        _hasher = hasher,
        _logger = logger,
        _clock = clock;

  final AuthDataSource _db;
  final PasswordHasher _hasher;
  final Logger _logger;
  final Clock _clock;

  static User _toUser(StoredUser s) => User(id: s.id, name: s.name, email: s.email, createdAt: s.createdAt);

  @override
  Future<Result<User>> register({required String name, required String email, required String password}) async {
    try {
      if (await _db.findByEmail(email) != null) {
        return const Failure('Já existe uma conta com este e-mail');
      }
      final salt = _hasher.newSalt();
      final hash = await _hasher.hash(password, salt);
      final now = _clock.now();
      final id = await _db.insertUser(name: name, email: email, passwordHash: hash, salt: salt, createdAt: now);
      await _db.saveSession(id);
      _logger.info('Conta criada (id $id)');
      return Success(User(id: id, name: name, email: email, createdAt: now));
    } on DuplicateEmailException {
      return const Failure('Já existe uma conta com este e-mail');
    } catch (e, s) {
      _logger.error('Falha ao criar conta', e, s);
      return Failure('Não foi possível criar a conta', e);
    }
  }

  @override
  Future<Result<User>> login({required String email, required String password}) async {
    try {
      final stored = await _db.findByEmail(email);
      // Mesma mensagem para e-mail inexistente e senha errada (não revela contas).
      if (stored == null || !await _hasher.verify(password, stored.salt, stored.passwordHash)) {
        return const Failure('E-mail ou senha incorretos');
      }
      await _db.saveSession(stored.id);
      _logger.info('Login (id ${stored.id})');
      return Success(_toUser(stored));
    } catch (e, s) {
      _logger.error('Falha no login', e, s);
      return Failure('Não foi possível entrar', e);
    }
  }

  @override
  Future<User?> currentUser() async {
    final id = await _db.sessionUserId();
    if (id == null) return null;
    final stored = await _db.findById(id);
    return stored == null ? null : _toUser(stored);
  }

  @override
  Future<void> logout() => _db.clearSession();
}
