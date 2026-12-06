import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/utils/text_validators.dart';
import 'package:app/app/presentation/services/auth_session.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

class RegisterState extends Equatable {
  const RegisterState({this.fieldErrors = const {}, this.strength = 0, this.busy = false, this.error, this.errorId = 0});

  /// Error per field: name, email, password, confirm.
  final Map<String, String?> fieldErrors;

  /// Password strength 0–1.
  final double strength;
  final bool busy;
  final String? error;
  final int errorId;

  RegisterState copyWith({Map<String, String?>? fieldErrors, double? strength, bool? busy, String? error}) =>
      RegisterState(
        fieldErrors: fieldErrors ?? this.fieldErrors,
        strength: strength ?? this.strength,
        busy: busy ?? this.busy,
        error: error,
        errorId: error == null ? errorId : errorId + 1,
      );

  @override
  List<Object?> get props => [fieldErrors, strength, busy, error, errorId];
}

/// Account creation form logic.
class RegisterController extends Cubit<RegisterState> {
  RegisterController({required AuthSession authSession})
      : _auth = authSession,
        super(const RegisterState());

  final AuthSession _auth;

  void passwordChanged(String value) => emit(state.copyWith(strength: TextValidators.strength(value)));

  /// Returns `true` when the account was created (and the user signed in).
  Future<bool> submit({
    required String name,
    required String email,
    required String password,
    required String confirmation,
  }) async {
    if (state.busy) return false;
    final errors = {
      'name': TextValidators.name(name),
      'email': TextValidators.email(email),
      'password': TextValidators.password(password),
      'confirm': TextValidators.confirmation(password, confirmation),
    };
    emit(state.copyWith(fieldErrors: errors));
    if (errors.values.any((e) => e != null)) return false;

    emit(state.copyWith(busy: true));
    final result = await _auth.register(name: name, email: email, password: password, confirmation: confirmation);
    if (isClosed) return false;
    switch (result) {
      case Success():
        emit(state.copyWith(busy: false));
        return true;
      case Failure(:final message):
        emit(state.copyWith(busy: false, error: message));
        return false;
    }
  }
}
