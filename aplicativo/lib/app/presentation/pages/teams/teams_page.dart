import 'package:app/app/core/utils/phone_number.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/teams/teams_controller.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/shared/herd/app_drawer.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Equipes: who answers for which animals. The team's phone is sent to each of
/// its boards over the air (SMS alerts) – nothing to do on the animals.
class TeamsPage extends StatelessWidget {
  const TeamsPage({super.key});

  Future<void> _edit(BuildContext context, {Team? team}) async {
    final controller = context.read<TeamsController>();
    final name = TextEditingController(text: team?.name ?? '');
    final responsible = TextEditingController(text: team?.responsible ?? '');
    final phone = TextEditingController(text: team?.phone ?? '');
    final ok = await showDialog<bool>(
      context: context,
      builder: (c) => AlertDialog(
        title: Text(team == null ? 'Nova equipe' : 'Editar equipe'),
        content: Column(mainAxisSize: MainAxisSize.min, children: [
          TextField(controller: name, decoration: const InputDecoration(labelText: 'Nome (ex.: Retiro Norte)')),
          TextField(controller: responsible, decoration: const InputDecoration(labelText: 'Responsável')),
          TextField(
            controller: phone,
            keyboardType: TextInputType.phone,
            decoration: const InputDecoration(labelText: 'Celular com DDI e DDD', hintText: '5581999999999'),
          ),
        ]),
        actions: [
          TextButton(onPressed: () => Navigator.pop(c, false), child: const Text('Cancelar')),
          FilledButton(onPressed: () => Navigator.pop(c, name.text.trim().isNotEmpty), child: const Text('Salvar')),
        ],
      ),
    );
    if (ok != true) return;
    await controller.save(Team(
      id: team?.id ?? TeamsController.newId(),
      name: name.text.trim(),
      responsible: responsible.text.trim(),
      phone: PhoneNumber.digits(phone.text),
    ));
  }

  Future<void> _assign(BuildContext context, Team team) async {
    final controller = context.read<TeamsController>();
    final herd = context.read<HerdSession>().state;
    final count = TextEditingController(text: '10');
    await showModalBottomSheet<void>(
      context: context,
      backgroundColor: BoviColors.surface,
      builder: (c) => SafeArea(
        child: ListView(shrinkWrap: true, padding: const EdgeInsets.all(BoviSpace.lg), children: [
          Text('Adicionar animais à ${team.name}', style: const TextStyle(fontWeight: FontWeight.w900, fontSize: 16)),
          const SizedBox(height: BoviSpace.md),
          const Text('Todos de uma área', style: TextStyle(color: BoviColors.textSecondary)),
          for (final a in herd.areas)
            ListTile(
              leading: const Icon(Icons.crop_free_rounded),
              title: Text(a.name),
              onTap: () {
                Navigator.pop(c);
                controller.assignArea(team.id, a.id);
              },
            ),
          const SizedBox(height: BoviSpace.md),
          const Text('Os próximos animais sem equipe', style: TextStyle(color: BoviColors.textSecondary)),
          Row(children: [
            Expanded(child: TextField(controller: count, keyboardType: TextInputType.number, decoration: const InputDecoration(labelText: 'Quantidade'))),
            const SizedBox(width: BoviSpace.md),
            FilledButton(
              onPressed: () {
                Navigator.pop(c);
                controller.assignNext(team.id, int.tryParse(count.text) ?? 0);
              },
              child: const Text('Adicionar'),
            ),
          ]),
          const SizedBox(height: BoviSpace.md),
          const Text('Ou selecione no Rebanho (toque e segure um animal).', style: TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
        ]),
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
    final herd = context.watch<HerdSession>().state;
    final controller = context.read<TeamsController>();
    final noTeam = herd.trackers.where((t) => t.tracker.teamId == null).length;
    return Scaffold(
      drawer: const AppDrawer(current: Routes.teams),
      appBar: AppBar(backgroundColor: BoviColors.background, title: const Text('Equipes')),
      floatingActionButton: FloatingActionButton.extended(
        onPressed: () => _edit(context),
        icon: const Icon(Icons.group_add_rounded),
        label: const Text('Nova equipe'),
      ),
      body: ListView(padding: const EdgeInsets.fromLTRB(BoviSpace.lg, BoviSpace.lg, BoviSpace.lg, 100), children: [
        Text('$noTeam animal(is) sem equipe recebem os alertas no número geral (Ajustes › Alertas).',
            style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
        const SizedBox(height: BoviSpace.md),
        if (herd.teams.isEmpty)
          const Padding(
            padding: EdgeInsets.all(BoviSpace.xl),
            child: Text('Crie equipes para dividir o rebanho entre os funcionários: cada uma recebe os alertas das suas placas.',
                textAlign: TextAlign.center, style: TextStyle(color: BoviColors.textSecondary)),
          ),
        for (final t in herd.teams)
          Padding(
            padding: const EdgeInsets.only(bottom: BoviSpace.md),
            child: GlassCard(
              child: Row(children: [
                const CircleAvatar(backgroundColor: BoviColors.surfaceHigh, child: Icon(Icons.groups_rounded, color: BoviColors.mint)),
                const SizedBox(width: BoviSpace.md),
                Expanded(
                  child: Column(crossAxisAlignment: CrossAxisAlignment.start, children: [
                    Text(t.name, style: const TextStyle(fontWeight: FontWeight.w900)),
                    Text(
                      [if (t.responsible.isNotEmpty) t.responsible, t.phone.isEmpty ? 'sem celular' : '+${t.phone}', '${controller.countOf(t.id)} animal(is)'].join(' · '),
                      style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12),
                    ),
                  ]),
                ),
                IconButton(tooltip: 'Adicionar animais', onPressed: () => _assign(context, t), icon: const Icon(Icons.playlist_add_rounded, color: BoviColors.mint)),
                PopupMenuButton<String>(
                  onSelected: (v) => v == 'edit' ? _edit(context, team: t) : controller.remove(t.id),
                  itemBuilder: (_) => const [
                    PopupMenuItem(value: 'edit', child: Text('Editar')),
                    PopupMenuItem(value: 'remove', child: Text('Remover')),
                  ],
                ),
              ]),
            ),
          ),
      ]),
    );
  }
}
