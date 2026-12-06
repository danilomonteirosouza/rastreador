import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/shared/herd/health_style.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/pressable.dart';
import 'package:flutter/material.dart';

/// One animal in a list: color, name, situation, last update, area and team.
class TrackerTile extends StatelessWidget {
  const TrackerTile({super.key, required this.view, this.onTap, this.selected = false, this.trailing});

  final TrackerView view;
  final VoidCallback? onTap;
  final bool selected;
  final Widget? trailing;

  @override
  Widget build(BuildContext context) {
    final t = view.tracker;
    final h = view.health;
    final details = [
      timeAgo(view.live.positionAt),
      if (view.area != null) view.area!.name,
      if (view.check != null && view.area != null) '${meters(view.check!.distanceMeters)} do centro',
      if (view.team != null) view.team!.name,
    ].join(' · ');
    return Pressable(
      onTap: onTap,
      child: AnimatedContainer(
        duration: BoviMotion.medium,
        padding: const EdgeInsets.symmetric(horizontal: BoviSpace.md, vertical: BoviSpace.md - 2),
        decoration: BoxDecoration(
          borderRadius: BorderRadius.circular(BoviRadius.md),
          color: selected ? BoviColors.mint.withValues(alpha: 0.10) : BoviColors.surfaceHigh.withValues(alpha: 0.55),
          border: Border.all(color: selected ? BoviColors.mint : BoviColors.glassBorder),
        ),
        child: Row(
          children: [
            Container(
              width: 14,
              height: 14,
              decoration: BoxDecoration(shape: BoxShape.circle, color: BoviColors.herdColor(t.colorIndex)),
            ),
            const SizedBox(width: BoviSpace.md),
            Expanded(
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Text(t.name, maxLines: 1, overflow: TextOverflow.ellipsis, style: const TextStyle(fontWeight: FontWeight.w800)),
                  Text(details,
                      maxLines: 1,
                      overflow: TextOverflow.ellipsis,
                      style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
                ],
              ),
            ),
            const SizedBox(width: BoviSpace.sm),
            trailing ??
                Container(
                  padding: const EdgeInsets.symmetric(horizontal: 8, vertical: 4),
                  decoration: BoxDecoration(
                    color: h.color.withValues(alpha: 0.14),
                    borderRadius: BorderRadius.circular(20),
                  ),
                  child: Row(mainAxisSize: MainAxisSize.min, children: [
                    Icon(h.icon, size: 14, color: h.color),
                    const SizedBox(width: 4),
                    Text(view.statusLabel, style: TextStyle(color: h.color, fontSize: 11, fontWeight: FontWeight.w700)),
                  ]),
                ),
          ],
        ),
      ),
    );
  }
}
