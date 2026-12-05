import 'package:flutter/animation.dart';
import 'package:flutter/painting.dart';

/// Paleta (tema escuro, contraste AA nos textos principais).
abstract final class BoviColors {
  static const background = Color(0xFF07111F);
  static const surface = Color(0xFF0E1B2E);
  static const surfaceHigh = Color(0xFF15253D);
  static const mint = Color(0xFF64FFDA);
  static const violet = Color(0xFF7C83FF);
  static const success = Color(0xFF3DDC97);
  static const warning = Color(0xFFFFC857);
  static const danger = Color(0xFFFF5C7A);
  static const textPrimary = Color(0xFFEAF2FF);
  static const textSecondary = Color(0xFF9FB0C8);
  static const textMuted = Color(0xFF64748B);
  static const glass = Color(0x1AFFFFFF);
  static const glassBorder = Color(0x33FFFFFF);

  static const brandGradient = LinearGradient(
    colors: [mint, violet],
    begin: Alignment.topLeft,
    end: Alignment.bottomRight,
  );
}

/// Espaçamentos (grade de 4 pt).
abstract final class BoviSpace {
  static const xs = 4.0;
  static const sm = 8.0;
  static const md = 12.0;
  static const lg = 16.0;
  static const xl = 24.0;
  static const xxl = 32.0;
}

/// Raios de canto.
abstract final class BoviRadius {
  static const sm = 12.0;
  static const md = 18.0;
  static const lg = 24.0;
  static const xl = 32.0;
}

/// Tempos e curvas de movimento (motion design).
abstract final class BoviMotion {
  static const fast = Duration(milliseconds: 160);
  static const medium = Duration(milliseconds: 320);
  static const slow = Duration(milliseconds: 600);
  static const stagger = Duration(milliseconds: 70);

  /// Entrada de elementos: desacelera no fim.
  static const emphasized = Cubic(0.2, 0, 0, 1);
  static const standard = Curves.easeInOutCubic;
  static const spring = Curves.elasticOut;
}
