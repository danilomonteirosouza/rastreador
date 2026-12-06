import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/user.dart';

/// Authentication contract.
abstract interface class AuthRepository {
  Future<Result<User>> register({required String name, required String email, required String password});

  Future<Result<User>> login({required String email, required String password});

  /// User of the remembered session (or `null`).
  Future<User?> currentUser();

  Future<void> logout();
}
