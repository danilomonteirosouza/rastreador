import 'package:app/app/presentation/shared/map/map_scene.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:flutter/material.dart';

/// Map marker of an animal: name chip over a colored dot (red when outside,
/// grey when silent, bigger when selected).
class AnimalMarker extends StatelessWidget {
  const AnimalMarker({super.key, required this.animal});

  final MapAnimal animal;

  @override
  Widget build(BuildContext context) {
    final base = Color(animal.colorValue);
    final color = animal.alert ? BoviColors.danger : (animal.silent ? BoviColors.textMuted : base);
    final size = animal.selected ? 26.0 : 20.0;
    return Column(
      mainAxisSize: MainAxisSize.min,
      children: [
        AnimatedContainer(
          duration: BoviMotion.medium,
          padding: const EdgeInsets.symmetric(horizontal: 8, vertical: 3),
          decoration: BoxDecoration(
            color: BoviColors.background.withValues(alpha: 0.85),
            borderRadius: BorderRadius.circular(10),
            border: Border.all(color: color.withValues(alpha: animal.selected ? 1 : 0.6), width: animal.selected ? 1.6 : 1),
          ),
          child: Text(
            animal.label,
            maxLines: 1,
            overflow: TextOverflow.ellipsis,
            style: TextStyle(fontSize: 11, fontWeight: FontWeight.w800, color: animal.alert ? BoviColors.danger : BoviColors.textPrimary),
          ),
        ),
        const SizedBox(height: 4),
        AnimatedContainer(
          duration: BoviMotion.medium,
          width: size,
          height: size,
          decoration: BoxDecoration(
            shape: BoxShape.circle,
            color: color,
            border: Border.all(color: BoviColors.background, width: 3),
            boxShadow: [BoxShadow(color: color.withValues(alpha: 0.55), blurRadius: animal.alert ? 18 : 10, spreadRadius: 1)],
          ),
        ),
      ],
    );
  }
}
