import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/areas/areas_controller.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/shared/herd/app_drawer.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Áreas (pastures): the boards receive their area over the air and send the
/// SMS by themselves when an animal leaves it.
class AreasPage extends StatelessWidget {
  const AreasPage({super.key});

  Future<void> _edit(BuildContext context, {Area? area}) async {
    final controller = context.read<AreasController>();
    final herd = context.read<HerdSession>().state;
    final withPosition = [for (final t in herd.trackers) if (t.live.position != null) t];
    final name = TextEditingController(text: area?.name ?? 'Pasto ${herd.areas.length + 1}');
    var radius = area?.radiusMeters ?? 500;
    String? from = area == null && withPosition.isNotEmpty ? withPosition.first.id : null;
    final ok = await showDialog<bool>(
      context: context,
      builder: (c) => StatefulBuilder(
        builder: (c, set) => AlertDialog(
          title: Text(area == null ? 'Nova área' : 'Editar área'),
          content: Column(mainAxisSize: MainAxisSize.min, children: [
            TextField(controller: name, decoration: const InputDecoration(labelText: 'Nome')),
            const SizedBox(height: BoviSpace.md),
            Row(children: [
              const Text('Raio'),
              Expanded(
                child: Slider(value: radius, min: 50, max: 5000, divisions: 99, label: '${radius.round()} m', onChanged: (v) => set(() => radius = v)),
              ),
              Text('${radius.round()} m'),
            ]),
            DropdownButtonFormField<String?>(
              initialValue: from,
              decoration: const InputDecoration(labelText: 'Centro'),
              items: [
                if (area != null) const DropdownMenuItem(value: null, child: Text('Manter o centro atual')),
                for (final t in withPosition) DropdownMenuItem(value: t.id, child: Text('Posição de ${t.tracker.name}')),
              ],
              onChanged: (v) => set(() => from = v),
            ),
            if (area == null && withPosition.isEmpty)
              const Padding(
                padding: EdgeInsets.only(top: BoviSpace.sm),
                child: Text('Nenhum animal com posição ainda: o centro vem da posição de um animal.',
                    style: TextStyle(color: BoviColors.warning, fontSize: 12)),
              ),
          ]),
          actions: [
            TextButton(onPressed: () => Navigator.pop(c, false), child: const Text('Cancelar')),
            FilledButton(
              onPressed: (area == null && from == null) ? null : () => Navigator.pop(c, name.text.trim().isNotEmpty),
              child: const Text('Salvar'),
            ),
          ],
        ),
      ),
    );
    if (ok != true) return;
    GeoPoint? center = area?.center;
    if (from != null) center = herd.byId(from!)?.live.position ?? center;
    if (center == null) return;
    await controller.save(Area(id: area?.id ?? AreasController.newId(), name: name.text.trim(), center: center, radiusMeters: radius));
  }

  @override
  Widget build(BuildContext context) {
    final herd = context.watch<HerdSession>().state;
    final controller = context.read<AreasController>();
    return Scaffold(
      drawer: const AppDrawer(current: Routes.areas),
      appBar: AppBar(backgroundColor: BoviColors.background, title: const Text('Áreas')),
      floatingActionButton: FloatingActionButton.extended(
        onPressed: () => _edit(context),
        icon: const Icon(Icons.add_location_alt_rounded),
        label: const Text('Nova área'),
      ),
      body: ListView(padding: const EdgeInsets.fromLTRB(BoviSpace.lg, BoviSpace.lg, BoviSpace.lg, 100), children: [
        if (herd.areas.isEmpty)
          const Padding(
            padding: EdgeInsets.all(BoviSpace.xl),
            child: Text('Crie áreas (pastos): quem sair da sua área gera alerta e SMS.',
                textAlign: TextAlign.center, style: TextStyle(color: BoviColors.textSecondary)),
          ),
        for (final a in herd.areas)
          Padding(
            padding: const EdgeInsets.only(bottom: BoviSpace.md),
            child: GlassCard(
              child: Row(children: [
                const CircleAvatar(backgroundColor: BoviColors.surfaceHigh, child: Icon(Icons.crop_free_rounded, color: BoviColors.violet)),
                const SizedBox(width: BoviSpace.md),
                Expanded(
                  child: Column(crossAxisAlignment: CrossAxisAlignment.start, children: [
                    Text(a.name, style: const TextStyle(fontWeight: FontWeight.w900)),
                    Text('raio ${a.radiusMeters.round()} m · ${controller.countOf(a.id)} animal(is)',
                        style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
                  ]),
                ),
                PopupMenuButton<String>(
                  onSelected: (v) => v == 'edit' ? _edit(context, area: a) : controller.remove(a.id),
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
