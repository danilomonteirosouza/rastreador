import 'package:bovitrace_auth/bovitrace_auth.dart';
import 'package:bovitrace_ui/bovitrace_ui.dart';
import 'package:flutter/material.dart';

import 'home_page.dart';

/// Rotas principais do aplicativo (sempre limpando a pilha anterior).
abstract final class AppNavigation {
  static void goHome(BuildContext context) => Navigator.of(context).pushAndRemoveUntil(
        BoviRoutes.fadeThrough<void>(const HomePage()),
        (_) => false,
      );

  static void goLogin(BuildContext context) => Navigator.of(context).pushAndRemoveUntil(
        BoviRoutes.fadeThrough<void>(Builder(
          builder: (ctx) => LoginPage(onAuthenticated: () => goHome(ctx)),
        )),
        (_) => false,
      );
}
