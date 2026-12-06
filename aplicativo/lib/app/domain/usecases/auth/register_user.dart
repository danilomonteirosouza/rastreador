import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/utils/text_validators.dart';
import 'package:app/app/domain/entities/user.dart';
import 'package:app/app/domain/repositories/auth_repository.dart';

/// Creates an account (validates before storing).
class RegisterUser {
  const RegisterUser(this._repository);

  final AuthRepository _repository;

  Future<Result<User>> call({
    required String name,
    required String email,
    required String password,
    required String confirmation,
  }) async {
    final error = TextValidators.name(name) ??
        TextValidators.email(email) ??
        TextValidators.password(password) ??
        TextValidators.confirmation(password, confirmation);
    if (error != null) return Failure(error);
    return _repository.register(name: name.trim(), email: email.trim().toLowerCase(), password: password);
  }
}
