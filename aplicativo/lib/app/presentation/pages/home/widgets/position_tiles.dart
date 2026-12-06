import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/stat_tile.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Latitude and longitude of the latest position.
class PositionTiles extends StatelessWidget {
  const PositionTiles({super.key});

  @override
  Widget build(BuildContext context) {
    final p = context.select((TelemetrySession t) => t.state.lastPosition);
    return Row(
      children: [
        Expanded(
          child: StatTile(
              label: 'Latitude', value: p == null ? '—' : p.latitude.toStringAsFixed(6), icon: Icons.swap_vert_rounded, monospace: true),
        ),
        const SizedBox(width: BoviSpace.md),
        Expanded(
          child: StatTile(
            label: 'Longitude',
            value: p == null ? '—' : p.longitude.toStringAsFixed(6),
            icon: Icons.swap_horiz_rounded,
            accent: BoviColors.violet,
            monospace: true,
          ),
        ),
      ],
    );
  }
}
