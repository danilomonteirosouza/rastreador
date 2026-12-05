import 'package:flutter/material.dart';

/// Cores e tema do aplicativo.
abstract final class AppColors {
  static const accent = Color(0xFF64FFDA);
  static const background = Color(0xFF0A192F);
  static const surface = Color(0xFF112240);
}

ThemeData buildAppTheme() => ThemeData(
      brightness: Brightness.dark,
      primaryColor: AppColors.accent,
      scaffoldBackgroundColor: AppColors.background,
      colorScheme: const ColorScheme.dark(primary: AppColors.accent, secondary: AppColors.surface),
    );
