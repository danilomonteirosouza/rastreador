import 'package:app/app/presentation/navigation/routes.dart';
import 'package:flutter/widgets.dart';
import 'package:get_it/get_it.dart';
import 'package:go_router/go_router.dart';

/// Safe navigation: only goes to registered routes. When a screen was removed,
/// the request falls back to an available route (or is ignored) instead of crashing.
class AppNavigator {
  AppNavigator(Iterable<String> registeredRoutes) : registered = Set.unmodifiable(registeredRoutes);

  final Set<String> registered;

  bool has(String name) => registered.contains(name);

  /// First registered route among [candidates] (or `null`).
  String? firstOf(Iterable<String> candidates) {
    for (final c in candidates) {
      if (has(c)) return c;
    }
    return null;
  }

  /// Replaces the stack with [name] (or with the fallbacks, in order).
  void go(BuildContext context, String name, {List<String> fallbacks = const [Routes.home, Routes.login]}) {
    final target = has(name) ? name : firstOf(fallbacks);
    if (target != null) GoRouter.of(context).goNamed(target);
  }

  /// Pushes [name] on top of the current screen (ignored when not registered).
  void push(BuildContext context, String name) {
    if (has(name)) GoRouter.of(context).pushNamed(name);
  }
}

/// Shorthand for screens: `context.goTo(Routes.home)`.
extension SafeNavigation on BuildContext {
  void goTo(String name) => GetIt.instance<AppNavigator>().go(this, name);
  void pushTo(String name) => GetIt.instance<AppNavigator>().push(this, name);
  bool canOpen(String name) => GetIt.instance<AppNavigator>().has(name);
}
