import 'package:bovitrace_core/bovitrace_core.dart';

import 'user.dart';

/// Porta de autenticação usada pela apresentação.
abstract interface class AuthRepository {
  Future<Result<User>> register({required String name, required String email, required String password});

  Future<Result<User>> login({required String email, required String password});

  /// Usuário da sessão lembrada (ou `null`).
  Future<User?> currentUser();

  Future<void> logout();
}
