import 'package:bovitrace_ui/bovitrace_ui.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

import '../bloc/monitoring_bloc.dart';

/// Cartão da cerca virtual: situação (dentro/fora), distância ao centro e raio.
class GeofenceCard extends StatelessWidget {
  const GeofenceCard({super.key});

  @override
  Widget build(BuildContext context) {
    final s = context.watch<MonitoringBloc>().state;
    final check = s.lastCheck;
    final hasFence = s.geofence != null;
    final outside = check != null && !check.inside;
    final color = !hasFence ? BoviColors.textSecondary : (outside ? BoviColors.danger : BoviColors.success);
    final label = !hasFence ? 'Cerca não definida' : (outside ? 'Fora da área' : 'Dentro da área');
    final distance = check == null ? '—' : _meters(check.distanceMeters);

    return AnimatedContainer(
      duration: BoviMotion.slow,
      curve: BoviMotion.emphasized,
      padding: const EdgeInsets.all(BoviSpace.lg),
      decoration: BoxDecoration(
        borderRadius: BorderRadius.circular(BoviRadius.md),
        color: color.withValues(alpha: 0.10),
        border: Border.all(color: color.withValues(alpha: 0.35)),
      ),
      child: Row(
        children: [
          AnimatedSwitcher(
            duration: BoviMotion.medium,
            transitionBuilder: (c, a) => ScaleTransition(scale: a, child: c),
            child: Icon(
              !hasFence ? Icons.radar_rounded : (outside ? Icons.warning_amber_rounded : Icons.verified_rounded),
              key: ValueKey(label),
              color: color,
              size: 30,
            ),
          ),
          const SizedBox(width: BoviSpace.md),
          Expanded(
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                AnimatedSwitcher(
                  duration: BoviMotion.medium,
                  child: Text(label,
                      key: ValueKey(label),
                      style: TextStyle(color: color, fontWeight: FontWeight.w800, fontSize: 15)),
                ),
                const SizedBox(height: 2),
                Text(
                  hasFence
                      ? 'Raio ${_meters(s.radiusMeters)} · distância do centro $distance'
                      : 'A primeira posição recebida define o centro',
                  style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12.5),
                ),
              ],
            ),
          ),
        ],
      ),
    );
  }

  static String _meters(double m) => m >= 1000 ? '${(m / 1000).toStringAsFixed(2)} km' : '${m.toStringAsFixed(0)} m';
}
