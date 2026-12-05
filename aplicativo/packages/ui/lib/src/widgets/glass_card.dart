import 'dart:ui';

import 'package:flutter/material.dart';

import '../tokens.dart';

/// Cartão de vidro: fundo translúcido com desfoque e borda luminosa.
class GlassCard extends StatelessWidget {
  const GlassCard({
    super.key,
    required this.child,
    this.padding = const EdgeInsets.all(BoviSpace.lg),
    this.radius = BoviRadius.lg,
    this.blur = 24,
    this.tint,
    this.borderColor,
  });

  final Widget child;
  final EdgeInsetsGeometry padding;
  final double radius;
  final double blur;

  /// Cor de fundo (padrão: branco a 10%).
  final Color? tint;
  final Color? borderColor;

  @override
  Widget build(BuildContext context) {
    final shape = BorderRadius.circular(radius);
    return ClipRRect(
      borderRadius: shape,
      child: BackdropFilter(
        filter: ImageFilter.blur(sigmaX: blur, sigmaY: blur),
        // Duas camadas: a cor do vidro e, por cima, um reflexo em gradiente
        // (numa só BoxDecoration o gradiente anularia a cor).
        child: DecoratedBox(
          decoration: BoxDecoration(
            borderRadius: shape,
            color: tint ?? BoviColors.surface.withValues(alpha: 0.72),
          ),
          child: DecoratedBox(
            decoration: BoxDecoration(
              borderRadius: shape,
              border: Border.all(color: borderColor ?? BoviColors.glassBorder),
              gradient: LinearGradient(
                begin: Alignment.topLeft,
                end: Alignment.bottomRight,
                colors: [Colors.white.withValues(alpha: 0.07), Colors.white.withValues(alpha: 0.0)],
              ),
            ),
            child: Padding(padding: padding, child: child),
          ),
        ),
      ),
    );
  }
}
