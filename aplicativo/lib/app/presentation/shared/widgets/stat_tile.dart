import 'package:flutter/material.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';

/// Metric tile: icon, label and value (value changes are animated).
class StatTile extends StatelessWidget {
  const StatTile({
    super.key,
    required this.label,
    required this.value,
    required this.icon,
    this.accent = BoviColors.mint,
    this.monospace = false,
  });

  final String label;
  final String value;
  final IconData icon;
  final Color accent;
  final bool monospace;

  @override
  Widget build(BuildContext context) {
    return Container(
      padding: const EdgeInsets.all(BoviSpace.md + 2),
      decoration: BoxDecoration(
        color: BoviColors.surfaceHigh.withValues(alpha: 0.6),
        borderRadius: BorderRadius.circular(BoviRadius.md),
        border: Border.all(color: BoviColors.glassBorder.withValues(alpha: 0.5)),
      ),
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          Row(
            children: [
              Container(
                padding: const EdgeInsets.all(6),
                decoration: BoxDecoration(color: accent.withValues(alpha: 0.14), borderRadius: BorderRadius.circular(10)),
                child: Icon(icon, size: 16, color: accent),
              ),
              const SizedBox(width: BoviSpace.sm),
              Flexible(
                child: Text(label.toUpperCase(),
                    overflow: TextOverflow.ellipsis,
                    style: const TextStyle(
                        color: BoviColors.textSecondary, fontSize: 10.5, fontWeight: FontWeight.w700, letterSpacing: 1)),
              ),
            ],
          ),
          const SizedBox(height: BoviSpace.sm + 2),
          AnimatedSwitcher(
            duration: BoviMotion.medium,
            transitionBuilder: (child, a) => FadeTransition(
              opacity: a,
              child: SlideTransition(
                  position: Tween(begin: const Offset(0, 0.4), end: Offset.zero)
                      .animate(CurvedAnimation(parent: a, curve: BoviMotion.emphasized)),
                  child: child),
            ),
            child: Text(
              value,
              key: ValueKey(value),
              maxLines: 1,
              overflow: TextOverflow.ellipsis,
              style: TextStyle(
                color: BoviColors.textPrimary,
                fontSize: 17,
                fontWeight: FontWeight.w700,
                fontFamily: monospace ? 'monospace' : null,
                fontFeatures: const [FontFeature.tabularFigures()],
              ),
            ),
          ),
        ],
      ),
    );
  }
}
