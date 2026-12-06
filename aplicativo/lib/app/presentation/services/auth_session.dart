import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/user.dart';
import 'package:app/app/domain/usecases/auth/login_user.dart';
import 'package:app/app/domain/usecases/auth/logout_user.dart';
import 'package:app/app/domain/usecases/auth/register_user.dart';
import 'package:app/app/domain/usecases/auth/restore_session.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

enum AuthStatus { unknown, unauthenticated, authenticated }

class AuthSessionState extends Equatable {
  const AuthSessionState({this.status = AuthStatus.unknown, this.user});

  final AuthStatus status;
  final User? user;

  bool get isAuthenticated => status == AuthStatus.authenticated;

  @override
  List<Object?> get props => [status, user];
}

/// App-wide signed-in user. Screens call it; the router reads it for redirects.
class AuthSession extends Cubit<AuthSessionState> {
  AuthSession({
    required RestoreSession restoreSession,
    required LoginUser loginUser,
    required RegisterUser registerUser,
    required LogoutUser logoutUser,
  })  : _restore = restoreSession,
        _login = loginUser,
        _register = registerUser,
        _logout = logoutUser,
        super(const AuthSessionState());

  final RestoreSession _restore;
  final LoginUser _login;
  final RegisterUser _register;
  final LogoutUser _logout;

  Future<void> restore() async {
    final user = await _restore();
    emit(user == null
        ? const AuthSessionState(status: AuthStatus.unauthenticated)
        : AuthSessionState(status: AuthStatus.authenticated, user: user));
  }

  Future<Result<User>> login({required String email, required String password}) async =>
      _handle(await _login(email: email, password: password));

  Future<Result<User>> register({
    required String name,
    required String email,
    required String password,
    required String confirmation,
  }) async =>
      _handle(await _register(name: name, email: email, password: password, confirmation: confirmation));

  Result<User> _handle(Result<User> result) {
    if (result case Success(:final value)) emit(AuthSessionState(status: AuthStatus.authenticated, user: value));
    return result;
  }

  Future<void> logout() async {
    await _logout();
    emit(const AuthSessionState(status: AuthStatus.unauthenticated));
  }
}
