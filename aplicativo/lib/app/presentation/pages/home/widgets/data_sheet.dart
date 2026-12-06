import 'package:app/app/presentation/pages/home/widgets/connect_cta.dart';
import 'package:app/app/presentation/pages/home/widgets/geofence_card.dart';
import 'package:app/app/presentation/pages/home/widgets/last_update_label.dart';
import 'package:app/app/presentation/pages/home/widgets/position_tiles.dart';
import 'package:app/app/presentation/pages/home/widgets/raw_message_line.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Draggable sheet with the tracker data.
class DataSheet extends StatelessWidget {
  const DataSheet({super.key, required this.scroll});

  final ScrollController scroll;

  @override
  Widget build(BuildContext context) {
    final connected = context.select((TelemetrySession t) => t.state.status.isConnected);
    final topic = context.select((SettingsStore s) => s.state.topic);
    final text = Theme.of(context).textTheme;

    return GlassCard(
      radius: BoviRadius.xl,
      blur: 30,
      padding: EdgeInsets.zero,
      tint: BoviColors.surface.withValues(alpha: 0.82),
      child: ListView(
        controller: scroll,
        padding: const EdgeInsets.fromLTRB(BoviSpace.xl, BoviSpace.md, BoviSpace.xl, BoviSpace.xxl),
        children: [
          Center(
            child: Container(
              width: 44,
              height: 5,
              decoration: BoxDecoration(color: BoviColors.glassBorder, borderRadius: BorderRadius.circular(8)),
            ),
          ),
          const SizedBox(height: BoviSpace.lg),
          Row(
            children: [
              Expanded(
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [Text('Rastreador', style: text.titleLarge), const SizedBox(height: 2), const LastUpdateLabel()],
                ),
              ),
              Container(
                padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 6),
                decoration: BoxDecoration(
                  color: BoviColors.violet.withValues(alpha: 0.15),
                  borderRadius: BorderRadius.circular(100),
                ),
                child: Row(
                  mainAxisSize: MainAxisSize.min,
                  children: [
                    const Icon(Icons.tag_rounded, size: 14, color: BoviColors.violet),
                    const SizedBox(width: 4),
                    Text(topic, style: const TextStyle(color: BoviColors.violet, fontWeight: FontWeight.w700)),
                  ],
                ),
              ),
            ],
          ),
          const SizedBox(height: BoviSpace.lg),
          AnimatedSwitcher(
            duration: BoviMotion.slow,
            switchInCurve: BoviMotion.emphasized,
            transitionBuilder: (child, a) => FadeTransition(
              opacity: a,
              child: SizeTransition(sizeFactor: a, alignment: Alignment.topCenter, child: child),
            ),
            child: connected
                ? const SizedBox.shrink(key: ValueKey('on'))
                : const Padding(
                    key: ValueKey('off'),
                    padding: EdgeInsets.only(bottom: BoviSpace.lg),
                    child: ConnectCta(),
                  ),
          ),
          const PositionTiles(),
          const SizedBox(height: BoviSpace.md),
          const GeofenceCard(),
          const SizedBox(height: BoviSpace.md),
          const RawMessageLine(),
        ],
      ),
    );
  }
}
