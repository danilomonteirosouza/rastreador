import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/utils/text_validators.dart';
import 'package:app/app/domain/entities/user.dart';
import 'package:app/app/domain/repositories/auth_repository.dart';

/// Signs in with e-mail and password.
class LoginUser {
  const LoginUser(this._repository);

  final AuthRepository _repository;

  Future<Result<User>> call({required String email, required String password}) async {
    final error = TextValidators.email(email) ?? (password.isEmpty ? 'Informe sua senha' : null);
    if (error != null) return Failure(error);
    return _repository.login(email: email.trim().toLowerCase(), password: password);
  }
}
