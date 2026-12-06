import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/login/login_controller.dart';
import 'package:app/app/presentation/pages/register/register_controller.dart';
import 'package:app/app/presentation/pages/splash/splash_controller.dart';
import 'package:flutter_test/flutter_test.dart';

import '../../data/repositories/auth_repository_test.dart' show MemoryAuthDataSource, buildSession;

void main() {
  test('splash goes to login without a session and to home with one', () async {
    final db = MemoryAuthDataSource();
    final splash = SplashController(authSession: buildSession(db), minimumDuration: Duration.zero);
    await splash.start();
    expect(splash.state, Routes.login);

    final auth = buildSession(db);
    await auth.register(name: 'Ana Lima', email: 'a@b.com', password: 'Senha123', confirmation: 'Senha123');
    final again = SplashController(authSession: buildSession(db), minimumDuration: Duration.zero);
    await again.start();
    expect(again.state, Routes.home);
  });

  test('login controller reports errors with a new errorId', () async {
    final c = LoginController(authSession: buildSession(MemoryAuthDataSource()));
    expect(await c.submit(email: 'x@y.com', password: 'Senha123'), isFalse);
    expect(c.state.error, 'E-mail ou senha incorretos');
    expect(c.state.errorId, 1);
    expect(c.state.busy, isFalse);
  });

  test('register controller validates each field and measures strength', () async {
    final c = RegisterController(authSession: buildSession(MemoryAuthDataSource()));
    expect(await c.submit(name: '', email: 'x', password: '1', confirmation: '2'), isFalse);
    expect(c.state.fieldErrors.values.where((e) => e != null).length, 4);
    c.passwordChanged('Abc12345!longa');
    expect(c.state.strength, 1.0);
    expect(await c.submit(name: 'Ana Lima', email: 'a@b.com', password: 'Senha123', confirmation: 'Senha123'), isTrue);
  });
}
