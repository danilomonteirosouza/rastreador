import 'package:flutter_secure_storage/flutter_secure_storage.dart';

/// Small secrets (broker password, cloud key) encrypted with the Android
/// Keystore / iOS Keychain – never in plain preferences.
abstract interface class SecretStore {
  Future<String?> read(String key);

  /// `null` or empty removes the key.
  Future<void> write(String key, String? value);
}

class SecureSecretStore implements SecretStore {
  SecureSecretStore([FlutterSecureStorage? storage]) : _storage = storage ?? const FlutterSecureStorage();

  final FlutterSecureStorage _storage;

  @override
  Future<String?> read(String key) => _storage.read(key: key);

  @override
  Future<void> write(String key, String? value) =>
      value == null || value.isEmpty ? _storage.delete(key: key) : _storage.write(key: key, value: value);
}
