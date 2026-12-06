import 'package:app/app/presentation/pages/settings/settings_controller.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/map/map_provider.dart';
import 'package:app/app/presentation/shared/map/map_provider_registry.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:app/app/presentation/shared/widgets/pressable.dart';
import 'package:app/app/presentation/shared/widgets/section_header.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';
import 'package:get_it/get_it.dart';

/// Map service selection (applied immediately).
class MapSection extends StatelessWidget {
  const MapSection({super.key});

  @override
  Widget build(BuildContext context) {
    final selected = context.select((SettingsStore s) => s.state.mapProviderId);
    final providers = GetIt.instance<MapProviderRegistry>().providers;
    return GlassCard(
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.stretch,
        children: [
          const SectionHeader(title: 'Mapa', subtitle: 'Serviço usado para desenhar o mapa', icon: Icons.map_rounded),
          const SizedBox(height: BoviSpace.lg),
          for (final p in providers) ...[
            _MapOptionTile(
              provider: p,
              selected: p.id == selected,
              onTap: p.requiresMissingKey ? null : () => context.read<SettingsController>().selectMap(p.id),
            ),
            const SizedBox(height: BoviSpace.sm),
          ],
        ],
      ),
    );
  }
}

class _MapOptionTile extends StatelessWidget {
  const _MapOptionTile({required this.provider, required this.selected, this.onTap});

  final MapProvider provider;
  final bool selected;
  final VoidCallback? onTap;

  @override
  Widget build(BuildContext context) {
    return Pressable(
      onTap: onTap,
      child: AnimatedContainer(
        duration: BoviMotion.medium,
        curve: BoviMotion.emphasized,
        padding: const EdgeInsets.all(BoviSpace.md + 2),
        decoration: BoxDecoration(
          borderRadius: BorderRadius.circular(BoviRadius.md),
          color: selected ? BoviColors.mint.withValues(alpha: 0.10) : BoviColors.surfaceHigh.withValues(alpha: 0.5),
          border: Border.all(color: selected ? BoviColors.mint : BoviColors.glassBorder, width: selected ? 1.6 : 1),
        ),
        child: Row(
          children: [
            Icon(Icons.layers_rounded, color: selected ? BoviColors.mint : BoviColors.textSecondary),
            const SizedBox(width: BoviSpace.md),
            Expanded(
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Text(provider.displayName, style: const TextStyle(fontWeight: FontWeight.w700)),
                  Text(provider.requiresMissingKey ? 'Requer chave de acesso' : 'Disponível',
                      style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
                ],
              ),
            ),
            AnimatedScale(
              scale: selected ? 1 : 0,
              duration: BoviMotion.medium,
              curve: Curves.easeOutBack,
              child: const Icon(Icons.check_circle_rounded, color: BoviColors.mint),
            ),
          ],
        ),
      ),
    );
  }
}
