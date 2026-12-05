import 'package:bovitrace_core/bovitrace_core.dart';

import 'auth_repository.dart';
import 'auth_validators.dart';
import 'user.dart';

/// Caso de uso: criar conta (valida antes de gravar).
class RegisterUser {
  const RegisterUser(this._repository);

  final AuthRepository _repository;

  Future<Result<User>> call({
    required String name,
    required String email,
    required String password,
    required String confirmation,
  }) async {
    final error = AuthValidators.name(name) ??
        AuthValidators.email(email) ??
        AuthValidators.password(password) ??
        AuthValidators.confirmation(password, confirmation);
    if (error != null) return Failure(error);
    return _repository.register(name: name.trim(), email: email.trim().toLowerCase(), password: password);
  }
}

/// Caso de uso: entrar com e-mail e senha.
class LoginUser {
  const LoginUser(this._repository);

  final AuthRepository _repository;

  Future<Result<User>> call({required String email, required String password}) async {
    final error = AuthValidators.email(email) ?? (password.isEmpty ? 'Informe sua senha' : null);
    if (error != null) return Failure(error);
    return _repository.login(email: email.trim().toLowerCase(), password: password);
  }
}
