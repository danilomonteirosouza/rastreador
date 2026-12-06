import 'dart:ui';

import 'package:flutter/material.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';

/// Glass card: blurred translucent background with a light border.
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

  /// Background tint (default: translucent surface color).
  final Color? tint;
  final Color? borderColor;

  @override
  Widget build(BuildContext context) {
    final shape = BorderRadius.circular(radius);
    return ClipRRect(
      borderRadius: shape,
      child: BackdropFilter(
        filter: ImageFilter.blur(sigmaX: blur, sigmaY: blur),
        // Two layers: the glass tint and, on top, a gradient highlight
        // (in a single BoxDecoration the gradient would override the color).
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
