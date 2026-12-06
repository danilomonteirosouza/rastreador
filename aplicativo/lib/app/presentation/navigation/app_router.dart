import 'package:app/app/core/modules/page_module.dart';
import 'package:app/app/presentation/navigation/app_navigator.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/services/auth_session.dart';
import 'package:flutter/material.dart';
import 'package:go_router/go_router.dart';

/// Builds the [GoRouter] from the registered screen modules.
///
/// * Routes come only from the modules in the list (a removed screen simply
///   has no route).
/// * `redirect`: without a session, private routes go to login; with a
///   session, login/register go to home (when those screens exist).
/// * Unknown locations fall back to an available screen.
class AppRouter {
  AppRouter({required List<PageModule> modules, required AuthSession auth, required AppNavigator navigator})
      : _auth = auth,
        _navigator = navigator {
    router = GoRouter(
      initialLocation: Routes.path(_navigator.firstOf([Routes.splash, Routes.home, Routes.login]) ?? Routes.splash),
      routes: [for (final m in modules) ...m.routes],
      redirect: _redirect,
      errorBuilder: (context, state) => const _FallbackScreen(),
    );
  }

  final AuthSession _auth;
  final AppNavigator _navigator;
  late final GoRouter router;

  String? _redirect(BuildContext context, GoRouterState state) {
    final location = state.matchedLocation.replaceFirst('/', '');
    if (location == Routes.splash) return null;
    final signedIn = _auth.state.isAuthenticated;
    if (!signedIn && !Routes.public.contains(location) && _navigator.has(Routes.login)) {
      return Routes.path(Routes.login);
    }
    if (signedIn && (location == Routes.login || location == Routes.register) && _navigator.has(Routes.home)) {
      return Routes.path(Routes.home);
    }
    return null;
  }
}

/// Shown for unknown locations: immediately moves to an available screen.
class _FallbackScreen extends StatefulWidget {
  const _FallbackScreen();

  @override
  State<_FallbackScreen> createState() => _FallbackScreenState();
}

class _FallbackScreenState extends State<_FallbackScreen> {
  @override
  void initState() {
    super.initState();
    WidgetsBinding.instance.addPostFrameCallback((_) {
      if (mounted) context.goTo(Routes.home);
    });
  }

  @override
  Widget build(BuildContext context) => const Scaffold(body: SizedBox.shrink());
}
