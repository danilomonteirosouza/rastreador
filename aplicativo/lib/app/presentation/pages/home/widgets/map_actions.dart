import 'package:app/app/presentation/pages/home/home_controller.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:app/app/presentation/shared/widgets/pressable.dart';
import 'package:flutter/material.dart';
import 'package:flutter_animate/flutter_animate.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Floating map actions: set geofence center and re-center on the tracker.
class MapActions extends StatelessWidget {
  const MapActions({super.key});

  @override
  Widget build(BuildContext context) {
    final controller = context.read<HomeController>();
    Widget fab(IconData icon, String tip, VoidCallback onTap) => Tooltip(
          message: tip,
          child: Pressable(
            onTap: onTap,
            child: GlassCard(padding: const EdgeInsets.all(14), radius: 18, child: Icon(icon, color: BoviColors.mint)),
          ),
        );

    return Column(
      children: [
        fab(Icons.flag_rounded, 'Usar posição atual como centro da cerca', controller.useTrackerAsGeofenceCenter),
        const SizedBox(height: BoviSpace.md),
        fab(Icons.my_location_rounded, 'Centralizar no rastreador', controller.recenterMap),
      ],
    ).animate().fadeIn(delay: 400.ms).scaleXY(begin: 0.6, curve: Curves.easeOutBack);
  }
}
