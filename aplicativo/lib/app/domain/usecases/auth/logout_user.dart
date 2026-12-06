import 'package:app/app/domain/repositories/auth_repository.dart';

/// Ends the remembered session.
class LogoutUser {
  const LogoutUser(this._repository);

  final AuthRepository _repository;

  Future<void> call() => _repository.logout();
}
