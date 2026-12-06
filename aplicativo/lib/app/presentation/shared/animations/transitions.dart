import 'package:animations/animations.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:flutter/material.dart';
import 'package:go_router/go_router.dart';

/// Material Motion transitions as `go_router` pages.
abstract final class BoviTransitions {
  /// Context switch (splash → login → home): fade through.
  static CustomTransitionPage<void> fadeThrough(GoRouterState state, Widget child) => CustomTransitionPage<void>(
        key: state.pageKey,
        transitionDuration: BoviMotion.slow,
        reverseTransitionDuration: BoviMotion.medium,
        child: child,
        transitionsBuilder: (_, animation, secondary, child) =>
            FadeThroughTransition(animation: animation, secondaryAnimation: secondary, child: child),
      );

  /// Sibling screens (login ⇄ register): horizontal shared axis.
  static CustomTransitionPage<void> sharedAxisHorizontal(GoRouterState state, Widget child) =>
      _sharedAxis(state, child, SharedAxisTransitionType.horizontal, Colors.transparent);

  /// Detail screens (home → settings): vertical shared axis.
  static CustomTransitionPage<void> sharedAxisVertical(GoRouterState state, Widget child) =>
      _sharedAxis(state, child, SharedAxisTransitionType.vertical, BoviColors.background);

  static CustomTransitionPage<void> _sharedAxis(
          GoRouterState state, Widget child, SharedAxisTransitionType type, Color fill) =>
      CustomTransitionPage<void>(
        key: state.pageKey,
        transitionDuration: BoviMotion.slow,
        reverseTransitionDuration: BoviMotion.medium,
        child: child,
        transitionsBuilder: (_, animation, secondary, child) => SharedAxisTransition(
          animation: animation,
          secondaryAnimation: secondary,
          transitionType: type,
          fillColor: fill,
          child: child,
        ),
      );
}
