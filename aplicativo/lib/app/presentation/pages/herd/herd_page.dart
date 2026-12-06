import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/herd/herd_controller.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/herd/app_drawer.dart';
import 'package:app/app/presentation/shared/herd/herd_summary.dart';
import 'package:app/app/presentation/shared/herd/tracker_form_sheet.dart';
import 'package:app/app/presentation/shared/herd/tracker_sheet.dart';
import 'package:app/app/presentation/shared/herd/tracker_tile.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:flutter/material.dart';
import 'package:flutter_animate/flutter_animate.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Herd list: search, filters, new boards and bulk actions (manager).
class HerdPage extends StatelessWidget {
  const HerdPage({super.key});

  Future<void> _pick(BuildContext context, {required bool team}) async {
    final herd = context.read<HerdSession>().state;
    final controller = context.read<HerdController>();
    final options = team
        ? [for (final t in herd.teams) (t.id, t.name)]
        : [for (final a in herd.areas) (a.id, '${a.name} · ${a.radiusMeters.round()} m')];
    final chosen = await showModalBottomSheet<(String?,)>(
      context: context,
      backgroundColor: BoviColors.surface,
      builder: (c) => SafeArea(
        child: ListView(shrinkWrap: true, children: [
          ListTile(title: Text(team ? 'Colocar na equipe' : 'Colocar na área', style: const TextStyle(fontWeight: FontWeight.w900))),
          for (final o in options) ListTile(title: Text(o.$2), onTap: () => Navigator.pop(c, (o.$1,))),
          ListTile(title: Text(team ? 'Sem equipe' : 'Sem área'), onTap: () => Navigator.pop(c, (null,))),
          if (options.isEmpty)
            Padding(
              padding: const EdgeInsets.all(BoviSpace.lg),
              child: Text(team ? 'Crie uma equipe no menu Equipes.' : 'Crie uma área no menu Áreas.',
                  style: const TextStyle(color: BoviColors.textSecondary)),
            ),
        ]),
      ),
    );
    if (chosen == null) return;
    team ? await controller.assignTeam(chosen.$1) : await controller.assignArea(chosen.$1);
  }

  @override
  Widget build(BuildContext context) {
    final herd = context.watch<HerdSession>().state;
    final s = context.watch<HerdController>().state;
    final controller = context.read<HerdController>();
    final manager = !context.select((SettingsStore st) => st.state.isEmployee);
    final list = controller.visible(herd);
    String label(HerdFilter f) => switch (f) {
          HerdFilter.all => 'Todos',
          HerdFilter.outside => 'Fora da área',
          HerdFilter.silent => 'Sem sinal',
          HerdFilter.noTeam => 'Sem equipe',
        };

    return Scaffold(
      drawer: const AppDrawer(current: Routes.herd),
      appBar: AppBar(
        backgroundColor: BoviColors.background,
        title: Text(s.selecting ? '${s.selection.length} selecionado(s)' : 'Rebanho (${herd.trackers.length})'),
        actions: [
          if (s.selecting) ...[
            IconButton(tooltip: 'Selecionar todos', onPressed: () => controller.selectAll(list.map((t) => t.id)), icon: const Icon(Icons.select_all_rounded)),
            IconButton(tooltip: 'Cancelar', onPressed: controller.clearSelection, icon: const Icon(Icons.close_rounded)),
          ],
        ],
      ),
      body: Column(children: [
        Padding(
          padding: const EdgeInsets.fromLTRB(BoviSpace.lg, BoviSpace.sm, BoviSpace.lg, 0),
          child: TextField(
            onChanged: controller.search,
            decoration: const InputDecoration(hintText: 'Buscar por nome ou placa', prefixIcon: Icon(Icons.search_rounded)),
          ),
        ),
        SizedBox(
          height: 52,
          child: ListView(
            scrollDirection: Axis.horizontal,
            padding: const EdgeInsets.symmetric(horizontal: BoviSpace.lg, vertical: BoviSpace.sm),
            children: [
              for (final f in HerdFilter.values)
                Padding(
                  padding: const EdgeInsets.only(right: BoviSpace.sm),
                  child: ChoiceChip(label: Text(label(f)), selected: s.filter == f, onSelected: (_) => controller.filterBy(f)),
                ),
            ],
          ),
        ),
        const HerdSummary(),
        Expanded(
          child: ListView(
            padding: const EdgeInsets.fromLTRB(BoviSpace.lg, BoviSpace.sm, BoviSpace.lg, 120),
            children: [
              if (manager && herd.discovered.isNotEmpty) ...[
                const Text('Placas novas', style: TextStyle(color: BoviColors.warning, fontWeight: FontWeight.w800)),
                const SizedBox(height: BoviSpace.sm),
                for (final d in herd.discovered)
                  Card(
                    color: BoviColors.warning.withValues(alpha: 0.08),
                    child: ListTile(
                      leading: const Icon(Icons.sensors_rounded, color: BoviColors.warning),
                      title: Text('Placa ${d.id.length > 4 ? d.id.substring(d.id.length - 4) : d.id}'),
                      subtitle: Text(d.model.isEmpty ? d.id : d.model),
                      trailing: FilledButton.tonal(
                        onPressed: () => showTrackerForm(context, info: d, position: context.read<HerdSession>().livePosition(d.id)),
                        child: const Text('Adicionar'),
                      ),
                    ),
                  ),
                const SizedBox(height: BoviSpace.md),
              ],
              if (list.isEmpty)
                const Padding(
                  padding: EdgeInsets.all(BoviSpace.xl),
                  child: Text('Nenhum animal aqui.', textAlign: TextAlign.center, style: TextStyle(color: BoviColors.textSecondary)),
                ),
              for (var i = 0; i < list.length; i++)
                Padding(
                  padding: const EdgeInsets.only(bottom: BoviSpace.sm),
                  child: GestureDetector(
                    onLongPress: manager ? () => controller.toggle(list[i].id) : null,
                    child: TrackerTile(
                      view: list[i],
                      selected: s.selection.contains(list[i].id),
                      trailing: s.selecting
                          ? Icon(s.selection.contains(list[i].id) ? Icons.check_circle_rounded : Icons.radio_button_unchecked_rounded,
                              color: BoviColors.mint)
                          : null,
                      onTap: () => s.selecting ? controller.toggle(list[i].id) : showTrackerSheet(context, list[i].id),
                    ),
                  ).animate().fadeIn(delay: Duration(milliseconds: (i * 25).clamp(0, 400))),
                ),
            ],
          ),
        ),
      ]),
      bottomNavigationBar: s.selecting
          ? SafeArea(
              child: Padding(
                padding: const EdgeInsets.all(BoviSpace.md),
                child: Row(children: [
                  Expanded(
                    child: FilledButton.icon(
                      onPressed: () => _pick(context, team: true),
                      icon: const Icon(Icons.groups_rounded),
                      label: const Text('Equipe'),
                    ),
                  ),
                  const SizedBox(width: BoviSpace.md),
                  Expanded(
                    child: FilledButton.tonalIcon(
                      onPressed: () => _pick(context, team: false),
                      icon: const Icon(Icons.crop_free_rounded),
                      label: const Text('Área'),
                    ),
                  ),
                ]),
              ),
            )
          : null,
    );
  }
}
