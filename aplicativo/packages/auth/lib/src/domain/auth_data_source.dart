/// Registro de usuário como guardado no armazenamento local.
class StoredUser {
  const StoredUser({
    required this.id,
    required this.name,
    required this.email,
    required this.passwordHash,
    required this.salt,
    required this.createdAt,
  });

  final int id;
  final String name;
  final String email;
  final String passwordHash;
  final String salt;
  final DateTime createdAt;
}

/// Porta de persistência local de usuários e sessão.
abstract interface class AuthDataSource {
  Future<StoredUser?> findByEmail(String email);
  Future<StoredUser?> findById(int id);

  /// Insere e devolve o id; lança [DuplicateEmailException] se o e-mail já existir.
  Future<int> insertUser({
    required String name,
    required String email,
    required String passwordHash,
    required String salt,
    required DateTime createdAt,
  });

  Future<int?> sessionUserId();
  Future<void> saveSession(int userId);
  Future<void> clearSession();
}

class DuplicateEmailException implements Exception {
  const DuplicateEmailException();
}
