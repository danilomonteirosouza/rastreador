import 'package:animations/animations.dart';
import 'package:flutter/material.dart';

import '../tokens.dart';

/// Rotas com as transições do Material Motion.
abstract final class BoviRoutes {
  /// Troca de contexto (splash → login → início): esmaece e aproxima.
  static Route<T> fadeThrough<T>(Widget page) => PageRouteBuilder<T>(
        transitionDuration: BoviMotion.slow,
        reverseTransitionDuration: BoviMotion.medium,
        pageBuilder: (_, __, ___) => page,
        transitionsBuilder: (_, animation, secondary, child) =>
            FadeThroughTransition(animation: animation, secondaryAnimation: secondary, child: child),
      );

  /// Navegação entre telas irmãs (login ⇄ cadastro): desliza no eixo horizontal.
  static Route<T> sharedAxis<T>(Widget page) => PageRouteBuilder<T>(
        transitionDuration: BoviMotion.slow,
        reverseTransitionDuration: BoviMotion.medium,
        pageBuilder: (_, __, ___) => page,
        transitionsBuilder: (_, animation, secondary, child) => SharedAxisTransition(
          animation: animation,
          secondaryAnimation: secondary,
          transitionType: SharedAxisTransitionType.horizontal,
          fillColor: Colors.transparent,
          child: child,
        ),
      );

  /// Abertura de detalhe (início → configurações): desliza no eixo vertical.
  static Route<T> sharedAxisVertical<T>(Widget page) => PageRouteBuilder<T>(
        transitionDuration: BoviMotion.slow,
        reverseTransitionDuration: BoviMotion.medium,
        pageBuilder: (_, __, ___) => page,
        transitionsBuilder: (_, animation, secondary, child) => SharedAxisTransition(
          animation: animation,
          secondaryAnimation: secondary,
          transitionType: SharedAxisTransitionType.vertical,
          fillColor: BoviColors.background,
          child: child,
        ),
      );
}
