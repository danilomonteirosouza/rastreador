import 'dart:convert';
import 'dart:isolate';
import 'dart:math';
import 'dart:typed_data';

import 'package:app/app/domain/repositories/password_hasher.dart';
import 'package:crypto/crypto.dart';

/// PBKDF2-HMAC-SHA256 (RFC 8018) with a random 16-byte salt.
///
/// Runs in a separate isolate so the UI never freezes.
class Pbkdf2PasswordHasher implements PasswordHasher {
  const Pbkdf2PasswordHasher({this.iterations = 60000, this.keyLength = 32, this.useIsolate = true});

  final int iterations;
  final int keyLength;
  final bool useIsolate;

  @override
  String newSalt() {
    final rnd = Random.secure();
    return base64Encode(List<int>.generate(16, (_) => rnd.nextInt(256)));
  }

  @override
  Future<String> hash(String password, String salt) {
    final it = iterations;
    final len = keyLength;
    if (!useIsolate) return Future.value(derive(password, salt, it, len));
    return Isolate.run(() => derive(password, salt, it, len));
  }

  @override
  Future<bool> verify(String password, String salt, String expectedHash) async =>
      _constantTimeEquals(await hash(password, salt), expectedHash);

  /// Stored format: `pbkdf2-sha256$<iterations>$<base64 key>`.
  static String derive(String password, String salt, int iterations, int keyLength) {
    final hmac = Hmac(sha256, utf8.encode(password));
    final saltBytes = base64Decode(salt);
    final blocks = (keyLength / 32).ceil();
    final out = BytesBuilder();

    for (var block = 1; block <= blocks; block++) {
      final counter = Uint8List(4)..buffer.asByteData().setUint32(0, block);
      var u = hmac.convert([...saltBytes, ...counter]).bytes;
      final t = Uint8List.fromList(u);
      for (var i = 1; i < iterations; i++) {
        u = hmac.convert(u).bytes;
        for (var j = 0; j < t.length; j++) {
          t[j] ^= u[j];
        }
      }
      out.add(t);
    }
    return 'pbkdf2-sha256\$$iterations\$${base64Encode(out.toBytes().sublist(0, keyLength))}';
  }

  static bool _constantTimeEquals(String a, String b) {
    if (a.length != b.length) return false;
    var diff = 0;
    for (var i = 0; i < a.length; i++) {
      diff |= a.codeUnitAt(i) ^ b.codeUnitAt(i);
    }
    return diff == 0;
  }
}
