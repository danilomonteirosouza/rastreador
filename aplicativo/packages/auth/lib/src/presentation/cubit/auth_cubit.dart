import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

import '../../domain/auth_repository.dart';
import '../../domain/usecases.dart';
import '../../domain/user.dart';

enum AuthStatus { unknown, unauthenticated, authenticated }

class AuthState extends Equatable {
  const AuthState({this.status = AuthStatus.unknown, this.user, this.busy = false, this.error, this.errorId = 0});

  final AuthStatus status;
  final User? user;

  /// Operação em andamento (botões mostram carregamento).
  final bool busy;
  final String? error;
  final int errorId;

  AuthState copyWith({AuthStatus? status, User? user, bool clearUser = false, bool? busy, String? error}) =>
      AuthState(
        status: status ?? this.status,
        user: clearUser ? null : (user ?? this.user),
        busy: busy ?? this.busy,
        error: error ?? this.error,
        errorId: error == null ? errorId : errorId + 1,
      );

  @override
  List<Object?> get props => [status, user, busy, error, errorId];
}

/// Estado da autenticação do aplicativo.
class AuthCubit extends Cubit<AuthState> {
  AuthCubit({required AuthRepository repository})
      : _repository = repository,
        _register = RegisterUser(repository),
        _login = LoginUser(repository),
        super(const AuthState());

  final AuthRepository _repository;
  final RegisterUser _register;
  final LoginUser _login;

  /// Restaura a sessão lembrada (chamado na splash).
  Future<void> restoreSession() async {
    final user = await _repository.currentUser();
    emit(user == null
        ? const AuthState(status: AuthStatus.unauthenticated)
        : AuthState(status: AuthStatus.authenticated, user: user));
  }

  Future<bool> login({required String email, required String password}) async {
    emit(state.copyWith(busy: true));
    final result = await _login(email: email, password: password);
    return _handle(result);
  }

  Future<bool> register({
    required String name,
    required String email,
    required String password,
    required String confirmation,
  }) async {
    emit(state.copyWith(busy: true));
    final result = await _register(name: name, email: email, password: password, confirmation: confirmation);
    return _handle(result);
  }

  bool _handle(Result<User> result) {
    switch (result) {
      case Success(:final value):
        emit(AuthState(status: AuthStatus.authenticated, user: value));
        return true;
      case Failure(:final message):
        emit(state.copyWith(busy: false, error: message));
        return false;
    }
  }

  Future<void> logout() async {
    await _repository.logout();
    emit(const AuthState(status: AuthStatus.unauthenticated));
  }
}
