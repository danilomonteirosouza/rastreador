import 'package:equatable/equatable.dart';

/// App user (no sensitive data).
class User extends Equatable {
  const User({required this.id, required this.name, required this.email, required this.createdAt});

  final int id;
  final String name;
  final String email;
  final DateTime createdAt;

  /// First name, for greetings.
  String get firstName => name.trim().split(RegExp(r'\s+')).first;

  /// Up to two initials for the avatar.
  String get initials {
    final parts = name.trim().split(RegExp(r'\s+')).where((p) => p.isNotEmpty).toList();
    if (parts.isEmpty) return '?';
    return (parts.first[0] + (parts.length > 1 ? parts.last[0] : '')).toUpperCase();
  }

  @override
  List<Object?> get props => [id, name, email, createdAt];
}
