import 'package:equatable/equatable.dart';

/// Usuário do aplicativo (sem dados sensíveis).
class User extends Equatable {
  const User({required this.id, required this.name, required this.email, required this.createdAt});

  final int id;
  final String name;
  final String email;
  final DateTime createdAt;

  /// Primeiro nome, para saudações.
  String get firstName => name.trim().split(RegExp(r'\s+')).first;

  /// Iniciais (até duas letras) para o avatar.
  String get initials {
    final parts = name.trim().split(RegExp(r'\s+')).where((p) => p.isNotEmpty).toList();
    if (parts.isEmpty) return '?';
    final first = parts.first[0];
    final last = parts.length > 1 ? parts.last[0] : '';
    return (first + last).toUpperCase();
  }

  @override
  List<Object?> get props => [id, name, email, createdAt];
}
