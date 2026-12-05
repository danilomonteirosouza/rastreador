import 'package:bovitrace_ui/bovitrace_ui.dart';
import 'package:flutter/material.dart';

/// Marcador do rastreador: ondas de radar animadas atrás do pino.
/// Fica vermelho quando o animal está fora da cerca.
class TrackerMarker extends StatelessWidget {
  const TrackerMarker({super.key, required this.alert, required this.online});

  final bool alert;
  final bool online;

  @override
  Widget build(BuildContext context) {
    final color = alert ? BoviColors.danger : BoviColors.mint;
    return Stack(
      alignment: Alignment.center,
      children: [
        if (online) BoviLottie(BoviAnimation.radar, size: 80, color: color),
        Container(
          width: 26,
          height: 26,
          decoration: BoxDecoration(
            shape: BoxShape.circle,
            color: color,
            border: Border.all(color: BoviColors.background, width: 4),
            boxShadow: [BoxShadow(color: color.withValues(alpha: 0.6), blurRadius: 16, spreadRadius: 2)],
          ),
        ),
      ],
    );
  }
}

/// Marcador do centro da cerca.
class FenceCenterMarker extends StatelessWidget {
  const FenceCenterMarker({super.key});

  @override
  Widget build(BuildContext context) {
    return Container(
      width: 18,
      height: 18,
      decoration: BoxDecoration(
        shape: BoxShape.circle,
        color: BoviColors.background,
        border: Border.all(color: BoviColors.violet, width: 4),
      ),
    );
  }
}
