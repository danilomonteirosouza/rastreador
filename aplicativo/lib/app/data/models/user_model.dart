import 'package:app/app/domain/entities/user.dart';

/// User row as stored in the local database (includes password hash and salt).
class UserModel {
  const UserModel({
    required this.id,
    required this.name,
    required this.email,
    required this.passwordHash,
    required this.salt,
    required this.createdAt,
  });

  factory UserModel.fromRow(Map<String, Object?> row) => UserModel(
        id: row['id']! as int,
        name: row['name']! as String,
        email: row['email']! as String,
        passwordHash: row['password_hash']! as String,
        salt: row['salt']! as String,
        createdAt: DateTime.parse(row['created_at']! as String),
      );

  final int id;
  final String name;
  final String email;
  final String passwordHash;
  final String salt;
  final DateTime createdAt;

  /// Domain entity (without password data).
  User toEntity() => User(id: id, name: name, email: email, createdAt: createdAt);
}
