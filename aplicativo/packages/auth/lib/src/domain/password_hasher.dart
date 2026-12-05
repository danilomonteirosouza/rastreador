/// Derivação de senha (as senhas nunca são guardadas em texto).
abstract interface class PasswordHasher {
  /// Sal aleatório novo (texto em base64).
  String newSalt();

  /// Hash da [password] com o [salt].
  Future<String> hash(String password, String salt);

  /// Compara em tempo constante.
  Future<bool> verify(String password, String salt, String expectedHash);
}
