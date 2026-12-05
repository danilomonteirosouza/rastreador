import 'package:animations/animations.dart';
import 'package:flutter/cupertino.dart' show CupertinoPageTransitionsBuilder;
import 'package:flutter/material.dart';

import 'tokens.dart';

/// Tema Material 3 escuro do BoviTrace.
ThemeData buildBoviTheme() {
  final scheme = ColorScheme.fromSeed(
    seedColor: BoviColors.mint,
    brightness: Brightness.dark,
  ).copyWith(
    primary: BoviColors.mint,
    onPrimary: BoviColors.background,
    secondary: BoviColors.violet,
    surface: BoviColors.surface,
    onSurface: BoviColors.textPrimary,
    error: BoviColors.danger,
  );

  final base = ThemeData(useMaterial3: true, colorScheme: scheme, brightness: Brightness.dark);
  final text = base.textTheme.apply(bodyColor: BoviColors.textPrimary, displayColor: BoviColors.textPrimary);

  return base.copyWith(
    scaffoldBackgroundColor: BoviColors.background,
    textTheme: text.copyWith(
      displaySmall: text.displaySmall?.copyWith(fontWeight: FontWeight.w800, letterSpacing: -1),
      headlineMedium: text.headlineMedium?.copyWith(fontWeight: FontWeight.w800, letterSpacing: -0.5),
      headlineSmall: text.headlineSmall?.copyWith(fontWeight: FontWeight.w700, letterSpacing: -0.3),
      titleLarge: text.titleLarge?.copyWith(fontWeight: FontWeight.w700),
      titleMedium: text.titleMedium?.copyWith(fontWeight: FontWeight.w600),
      labelLarge: text.labelLarge?.copyWith(fontWeight: FontWeight.w700, letterSpacing: 0.3),
      bodyMedium: text.bodyMedium?.copyWith(color: BoviColors.textSecondary, height: 1.4),
    ),
    snackBarTheme: SnackBarThemeData(
      behavior: SnackBarBehavior.floating,
      backgroundColor: BoviColors.surfaceHigh,
      contentTextStyle: const TextStyle(color: BoviColors.textPrimary, fontWeight: FontWeight.w500),
      shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(BoviRadius.md)),
    ),
    pageTransitionsTheme: const PageTransitionsTheme(builders: {
      TargetPlatform.android: FadeThroughPageTransitionsBuilder(),
      TargetPlatform.iOS: CupertinoPageTransitionsBuilder(),
    }),
    sliderTheme: base.sliderTheme.copyWith(
      activeTrackColor: BoviColors.mint,
      inactiveTrackColor: BoviColors.surfaceHigh,
      thumbColor: BoviColors.mint,
      overlayColor: BoviColors.mint.withValues(alpha: 0.15),
    ),
    dividerColor: BoviColors.glassBorder,
  );
}
