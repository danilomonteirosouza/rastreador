import 'package:app/app/presentation/pages/settings/settings_controller.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/bovi_button.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:app/app/presentation/shared/widgets/section_header.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Geofence radius (saved on release) and "use current position as center".
class GeofenceSection extends StatefulWidget {
  const GeofenceSection({super.key});

  @override
  State<GeofenceSection> createState() => _GeofenceSectionState();
}

class _GeofenceSectionState extends State<GeofenceSection> {
  late double _radius = context.read<SettingsStore>().state.radiusMeters.clamp(50, 5000).toDouble();

  @override
  Widget build(BuildContext context) {
    final label = _radius >= 1000 ? '${(_radius / 1000).toStringAsFixed(2)} km' : '${_radius.toStringAsFixed(0)} m';
    final controller = context.read<SettingsController>();
    return GlassCard(
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.stretch,
        children: [
          const SectionHeader(title: 'Cerca virtual', subtitle: 'Área em que o animal pode circular', icon: Icons.radar_rounded),
          const SizedBox(height: BoviSpace.lg),
          Row(
            children: [
              const Text('Raio', style: TextStyle(color: BoviColors.textSecondary)),
              const Spacer(),
              AnimatedSwitcher(
                duration: BoviMotion.fast,
                child: Text(label,
                    key: ValueKey(label), style: const TextStyle(fontWeight: FontWeight.w800, fontSize: 18, color: BoviColors.mint)),
              ),
            ],
          ),
          Slider(
            value: _radius,
            min: 50,
            max: 5000,
            divisions: 99,
            onChanged: (v) => setState(() => _radius = v),
            onChangeEnd: controller.saveRadius,
          ),
          const SizedBox(height: BoviSpace.sm),
          BoviButton(
            label: 'Usar posição atual como centro',
            icon: Icons.my_location_rounded,
            style: BoviButtonStyle.tonal,
            onPressed: () {
              controller.useTrackerAsGeofenceCenter();
              Navigator.of(context).maybePop();
            },
          ),
        ],
      ),
    );
  }
}
