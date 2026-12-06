import 'dart:async';

import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/presentation/services/auth_session.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';

/// Applies the profile the Admin gave to the signed-in person (shared register,
/// by e-mail) to this phone. The first person of an empty register becomes the
/// Admin; someone not registered waits as an employee without a team (sees
/// nothing) until the Admin adds them.
class AccessSync {
  AccessSync({required AuthSession auth, required HerdSession herd, required SettingsStore settings, required Logger logger})
      : _auth = auth,
        _herd = herd,
        _settings = settings,
        _logger = logger {
    _subscriptions = [
      auth.stream.listen((_) => _apply()),
      herd.stream.listen((_) => _apply()),
    ];
    _apply();
  }

  final AuthSession _auth;
  final HerdSession _herd;
  final SettingsStore _settings;
  final Logger _logger;
  late final List<StreamSubscription<Object?>> _subscriptions;
  bool _bootstrapping = false;

  /// Profile for [email] given the register. `null` = keep the current one
  /// (register not received yet).
  static (AppRole, String)? resolve({required List<UserAccess> users, required String email, required bool synced}) {
    for (final u in users) {
      if (u.id == UserAccess.keyOf(email)) return (u.role, u.teamId ?? '');
    }
    if (!synced) return null;
    return users.isEmpty ? (AppRole.admin, '') : (AppRole.employee, '');
  }

  Future<void> _apply() async {
    final user = _auth.state.user;
    if (user == null) return;
    final herd = _herd.state;
    final profile = resolve(users: herd.users, email: user.email, synced: herd.registrySynced);
    if (profile == null) return;
    final (role, teamId) = profile;
    if (herd.users.isEmpty && role == AppRole.admin && !_bootstrapping) {
      // Empty register: this person starts it as the Admin.
      _bootstrapping = true;
      _logger.info('Empty user register: ${user.email} becomes the Admin');
      await _herd.saveUser(UserAccess(email: user.email, name: user.name, role: AppRole.admin));
    }
    final s = _settings.state;
    if (s.role != role || s.teamId != teamId) {
      _logger.info('Profile of ${user.email}: ${role.name}${teamId.isEmpty ? '' : ' ($teamId)'}');
      await _settings.update((c) => c.copyWith(role: role, teamId: teamId));
    }
  }

  Future<void> dispose() async {
    for (final s in _subscriptions) {
      await s.cancel();
    }
  }
}
