import 'package:app/app/presentation/navigation/app_navigator.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/home/home_controller.dart';
import 'package:app/app/presentation/pages/home/widgets/connect_cta.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:app/app/presentation/shared/herd/herd_summary.dart';
import 'package:app/app/presentation/shared/herd/tracker_form_sheet.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:flutter/material.dart';
import 'package:flutter_animate/flutter_animate.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Bottom panel: herd counts, boards waiting to be added, or the connect card.
class HerdPanel extends StatelessWidget {
  const HerdPanel({super.key});

  @override
  Widget build(BuildContext context) {
    final connected = context.select((TelemetrySession t) => t.state.status.isConnected);
    final herd = context.watch<HerdSession>().state;
    return GlassCard(
      padding: const EdgeInsets.all(BoviSpace.md),
      tint: BoviColors.surface.withValues(alpha: 0.85),
      child: Column(
        mainAxisSize: MainAxisSize.min,
        crossAxisAlignment: CrossAxisAlignment.stretch,
        children: [
          if (!connected) const ConnectCta(),
          if (connected) ...[
            for (final d in herd.discovered.take(2))
              Padding(
                padding: const EdgeInsets.only(bottom: BoviSpace.sm),
                child: _NewBoardCard(
                  title: 'Nova placa encontrada',
                  subtitle: 'Placa ${d.id.length > 4 ? d.id.substring(d.id.length - 4) : d.id}${d.model.isEmpty ? '' : ' · ${d.model}'}',
                  onAdd: () => showTrackerForm(context, info: d, position: context.read<HerdSession>().livePosition(d.id)),
                ).animate().fadeIn().slideY(begin: 0.3, curve: BoviMotion.emphasized),
              ),
            if (herd.discovered.length > 2)
              Text('+${herd.discovered.length - 2} placas novas', textAlign: TextAlign.center, style: const TextStyle(color: BoviColors.warning)),
            if (herd.trackers.isEmpty && herd.discovered.isEmpty)
              const Padding(
                padding: EdgeInsets.all(BoviSpace.sm),
                child: Text('Ligue uma placa: ela aparece aqui para você dar um nome.',
                    textAlign: TextAlign.center, style: TextStyle(color: BoviColors.textSecondary)),
              ),
            if (herd.trackers.isNotEmpty)
              Row(children: [
                Expanded(child: HerdSummary(onTap: (_) => context.pushTo(Routes.herd))),
                IconButton(
                  tooltip: 'Ver todos no mapa',
                  onPressed: context.read<HomeController>().fitHerd,
                  icon: const Icon(Icons.fit_screen_rounded, color: BoviColors.mint),
                ),
                if (context.canOpen(Routes.herd))
                  IconButton(
                    tooltip: 'Lista do rebanho',
                    onPressed: () => context.pushTo(Routes.herd),
                    icon: const Icon(Icons.format_list_bulleted_rounded, color: BoviColors.mint),
                  ),
              ]),
          ],
        ],
      ),
    );
  }
}

class _NewBoardCard extends StatelessWidget {
  const _NewBoardCard({required this.title, required this.subtitle, required this.onAdd});

  final String title;
  final String subtitle;
  final VoidCallback onAdd;

  @override
  Widget build(BuildContext context) => Container(
        padding: const EdgeInsets.all(BoviSpace.md),
        decoration: BoxDecoration(
          color: BoviColors.warning.withValues(alpha: 0.10),
          borderRadius: BorderRadius.circular(BoviRadius.md),
          border: Border.all(color: BoviColors.warning.withValues(alpha: 0.5)),
        ),
        child: Row(children: [
          const Icon(Icons.sensors_rounded, color: BoviColors.warning),
          const SizedBox(width: BoviSpace.md),
          Expanded(
            child: Column(crossAxisAlignment: CrossAxisAlignment.start, children: [
              Text(title, style: const TextStyle(fontWeight: FontWeight.w800)),
              Text(subtitle, style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
            ]),
          ),
          FilledButton.tonal(onPressed: onAdd, child: const Text('Adicionar')),
        ]),
      );
}
