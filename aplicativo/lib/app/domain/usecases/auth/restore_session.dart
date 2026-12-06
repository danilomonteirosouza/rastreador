import 'package:app/app/domain/entities/user.dart';
import 'package:app/app/domain/repositories/auth_repository.dart';

/// Returns the user of the remembered session, if any.
class RestoreSession {
  const RestoreSession(this._repository);

  final AuthRepository _repository;

  Future<User?> call() => _repository.currentUser();
}
