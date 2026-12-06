/// Route names (each one belongs to a screen module). Screens navigate by
/// name only, so no page ever imports another page.
abstract final class Routes {
  static const splash = 'splash';
  static const login = 'login';
  static const register = 'register';
  static const home = 'home';
  static const settings = 'settings';

  /// Routes reachable without a signed-in user.
  static const public = {splash, login, register};

  static String path(String name) => '/$name';
}
