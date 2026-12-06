import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/shared/herd/health_style.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// "12 na área · 1 fora · 2 sem sinal" – counts of the herd.
class HerdSummary extends StatelessWidget {
  const HerdSummary({super.key, this.onTap});

  final void Function(TrackerHealth health)? onTap;

  @override
  Widget build(BuildContext context) {
    final herd = context.watch<HerdSession>().state;
    Widget chip(TrackerHealth h) {
      final n = herd.count(h);
      return InkWell(
        borderRadius: BorderRadius.circular(20),
        onTap: onTap == null ? null : () => onTap!(h),
        child: Padding(
          padding: const EdgeInsets.symmetric(horizontal: 6, vertical: 4),
          child: Row(mainAxisSize: MainAxisSize.min, children: [
            Icon(h.icon, size: 15, color: n == 0 ? BoviColors.textMuted : h.color),
            const SizedBox(width: 4),
            Text('$n', style: TextStyle(fontWeight: FontWeight.w900, color: n == 0 ? BoviColors.textMuted : h.color)),
            const SizedBox(width: 3),
            Text(h == TrackerHealth.online ? 'na área' : h == TrackerHealth.outside ? 'fora' : h == TrackerHealth.silent ? 'sem sinal' : 'aguardando',
                style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
          ]),
        ),
      );
    }

    return Wrap(
      alignment: WrapAlignment.center,
      spacing: 4,
      children: [
        chip(TrackerHealth.online),
        chip(TrackerHealth.outside),
        chip(TrackerHealth.silent),
        if (herd.count(TrackerHealth.waiting) > 0) chip(TrackerHealth.waiting),
      ],
    );
  }
}
