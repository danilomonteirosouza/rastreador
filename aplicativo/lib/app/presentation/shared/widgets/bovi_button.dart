import 'package:flutter/material.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/pressable.dart';

enum BoviButtonStyle { gradient, tonal, danger, ghost }

/// Primary button: gradient, animated loading state and press-to-scale feedback.
class BoviButton extends StatelessWidget {
  const BoviButton({
    super.key,
    required this.label,
    this.onPressed,
    this.icon,
    this.loading = false,
    this.style = BoviButtonStyle.gradient,
    this.height = 56,
  });

  final String label;
  final VoidCallback? onPressed;
  final IconData? icon;
  final bool loading;
  final BoviButtonStyle style;
  final double height;

  bool get _enabled => onPressed != null && !loading;

  @override
  Widget build(BuildContext context) {
    final (Gradient? gradient, Color? color, Color fg) = switch (style) {
      BoviButtonStyle.gradient => (BoviColors.brandGradient, null, BoviColors.background),
      BoviButtonStyle.tonal => (null, BoviColors.surfaceHigh, BoviColors.textPrimary),
      BoviButtonStyle.danger => (null, BoviColors.danger.withValues(alpha: 0.16), BoviColors.danger),
      BoviButtonStyle.ghost => (null, Colors.transparent, BoviColors.mint),
    };

    return Pressable(
      onTap: _enabled ? onPressed : null,
      child: AnimatedOpacity(
        opacity: onPressed == null ? 0.45 : 1,
        duration: BoviMotion.medium,
        child: Container(
          height: height,
          width: double.infinity,
          decoration: BoxDecoration(
            gradient: gradient,
            color: color,
            borderRadius: BorderRadius.circular(BoviRadius.md),
            border: style == BoviButtonStyle.ghost ? Border.all(color: BoviColors.glassBorder) : null,
            boxShadow: style == BoviButtonStyle.gradient && _enabled
                ? [BoxShadow(color: BoviColors.mint.withValues(alpha: 0.30), blurRadius: 24, offset: const Offset(0, 8))]
                : null,
          ),
          alignment: Alignment.center,
          child: AnimatedSwitcher(
            duration: BoviMotion.medium,
            transitionBuilder: (child, a) => FadeTransition(
              opacity: a,
              child: ScaleTransition(scale: Tween(begin: 0.8, end: 1.0).animate(a), child: child),
            ),
            child: loading
                ? SizedBox(
                    key: const ValueKey('loading'),
                    width: 22,
                    height: 22,
                    child: CircularProgressIndicator(strokeWidth: 2.6, color: fg),
                  )
                : Row(
                    key: ValueKey(label),
                    mainAxisSize: MainAxisSize.min,
                    children: [
                      if (icon != null) ...[Icon(icon, color: fg, size: 20), const SizedBox(width: BoviSpace.sm)],
                      Text(label,
                          style: TextStyle(color: fg, fontWeight: FontWeight.w800, fontSize: 15, letterSpacing: 0.4)),
                    ],
                  ),
          ),
        ),
      ),
    );
  }
}
