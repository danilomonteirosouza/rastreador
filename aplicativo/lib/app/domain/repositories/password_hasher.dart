/// Password derivation (passwords are never stored as plain text).
abstract interface class PasswordHasher {
  /// New random salt (base64).
  String newSalt();

  Future<String> hash(String password, String salt);

  /// Constant-time comparison.
  Future<bool> verify(String password, String salt, String expectedHash);
}
