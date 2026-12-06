import 'package:app/app/core/errors/result.dart';
import 'package:app/app/presentation/services/auth_session.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

class LoginState extends Equatable {
  const LoginState({this.busy = false, this.error, this.errorId = 0});

  final bool busy;
  final String? error;

  /// Changes on every error (drives the shake animation and the snackbar).
  final int errorId;

  @override
  List<Object?> get props => [busy, error, errorId];
}

/// Login form logic.
class LoginController extends Cubit<LoginState> {
  LoginController({required AuthSession authSession})
      : _auth = authSession,
        super(const LoginState());

  final AuthSession _auth;

  /// Returns `true` when signed in.
  Future<bool> submit({required String email, required String password}) async {
    if (state.busy) return false;
    emit(LoginState(busy: true, errorId: state.errorId));
    final result = await _auth.login(email: email, password: password);
    if (isClosed) return false;
    switch (result) {
      case Success():
        emit(LoginState(errorId: state.errorId));
        return true;
      case Failure(:final message):
        emit(LoginState(error: message, errorId: state.errorId + 1));
        return false;
    }
  }
}
