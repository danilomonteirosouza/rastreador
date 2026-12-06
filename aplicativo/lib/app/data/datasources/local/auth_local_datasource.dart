import 'package:app/app/data/models/user_model.dart';

/// Local persistence contract for users and the session.
abstract interface class AuthLocalDataSource {
  Future<UserModel?> findByEmail(String email);
  Future<UserModel?> findById(int id);

  /// Inserts and returns the id; throws [DuplicateEmailException] on a repeated e-mail.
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
