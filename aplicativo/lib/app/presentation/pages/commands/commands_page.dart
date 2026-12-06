import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/commands/commands_controller.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/herd/app_drawer.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:app/app/presentation/shared/widgets/section_header.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Comandos: outputs of each board (from its own port report) – switch them on
/// one animal or the whole herd; the manager adds outputs on free ports only.
class CommandsPage extends StatelessWidget {
  const CommandsPage({super.key});

  @override
  Widget build(BuildContext context) {
    final herd = context.watch<HerdSession>().state;
    final s = context.watch<CommandsController>().state;
    final controller = context.read<CommandsController>();
    final manager = !context.select((SettingsStore st) => st.state.isEmployee);
    final board = herd.byId(s.boardId ?? '') ?? (herd.trackers.isEmpty ? null : herd.trackers.first);
    final ports = board?.ports;

    return BlocListener<CommandsController, CommandsState>(
      listenWhen: (a, b) => a.noticeId != b.noticeId && b.notice != null,
      listener: (c, st) => ScaffoldMessenger.of(c).showSnackBar(SnackBar(content: Text(st.notice!))),
      child: Scaffold(
        drawer: const AppDrawer(current: Routes.commands),
        appBar: AppBar(backgroundColor: BoviColors.background, title: const Text('Comandos')),
        body: board == null
            ? const Center(child: Text('Adicione animais ao rebanho primeiro.', style: TextStyle(color: BoviColors.textSecondary)))
            : ListView(padding: const EdgeInsets.all(BoviSpace.lg), children: [
                DropdownButtonFormField<String>(
                  initialValue: board.id,
                  decoration: const InputDecoration(labelText: 'Placa', prefixIcon: Icon(Icons.memory_rounded)),
                  items: [
                    for (final t in herd.trackers) DropdownMenuItem(value: t.id, child: Text('${t.tracker.name} · placa ${t.tracker.shortId}')),
                  ],
                  onChanged: (id) => id == null ? null : controller.selectBoard(id),
                ),
                const SizedBox(height: BoviSpace.md),
                SegmentedButton<bool>(
                  segments: const [
                    ButtonSegment(value: false, label: Text('Neste animal'), icon: Icon(Icons.pets_rounded)),
                    ButtonSegment(value: true, label: Text('Em todo o rebanho'), icon: Icon(Icons.groups_2_rounded)),
                  ],
                  selected: {s.wholeHerd},
                  onSelectionChanged: (v) => controller.setWholeHerd(v.first),
                ),
                const SizedBox(height: BoviSpace.lg),
                GlassCard(
                  child: Column(crossAxisAlignment: CrossAxisAlignment.stretch, children: [
                    SectionHeader(
                      title: 'Saídas de ${board.tracker.name}',
                      subtitle: s.wholeHerd ? 'O comando vai para todas as placas com a mesma saída' : 'O comando vai só para esta placa',
                      icon: Icons.toggle_on_rounded,
                      trailing: manager && ports != null && ports.free.isNotEmpty
                          ? IconButton(
                              tooltip: 'Nova saída',
                              onPressed: () => _editOutput(context, ports: ports),
                              icon: const Icon(Icons.add_circle_rounded, color: BoviColors.mint),
                            )
                          : null,
                    ),
                    if (ports == null)
                      const Padding(
                        padding: EdgeInsets.only(top: BoviSpace.md),
                        child: Text('A placa ainda não informou as portas (precisa estar conectada, com o firmware v4).',
                            style: TextStyle(color: BoviColors.textSecondary)),
                      ),
                    if (ports != null && ports.used.isEmpty)
                      const Padding(
                        padding: EdgeInsets.only(top: BoviSpace.md),
                        child: Text('Nenhuma saída. Toque em + para criar (ex.: Sirene na porta 32).',
                            style: TextStyle(color: BoviColors.textSecondary)),
                      ),
                    for (final o in ports?.used ?? const <OutputState>[])
                      _OutputRow(
                        output: o,
                        manager: manager,
                        onSwitch: (on, pulse) => controller.switchOutput(o.spec, on: on, pulseSeconds: pulse),
                        onEdit: () => _editOutput(context, ports: ports!, editing: o.spec),
                        onRemove: () => controller.removeOutput(o.spec),
                      ),
                  ]),
                ),
                if (ports != null) ...[
                  const SizedBox(height: BoviSpace.lg),
                  GlassCard(
                    child: Column(crossAxisAlignment: CrossAxisAlignment.stretch, children: [
                      const SectionHeader(title: 'Portas da placa', subtitle: 'Informadas pela própria placa', icon: Icons.developer_board_rounded),
                      const SizedBox(height: BoviSpace.sm),
                      Wrap(spacing: 6, runSpacing: 6, children: [
                        for (final p in ports.free) _PortChip(label: 'GPIO $p', detail: 'livre', color: BoviColors.success),
                        for (final o in ports.used) _PortChip(label: 'GPIO ${o.spec.pin}', detail: o.spec.name, color: BoviColors.mint),
                        for (final e in ports.reserved.entries) _PortChip(label: 'GPIO ${e.key}', detail: e.value, color: BoviColors.textMuted),
                      ]),
                    ]),
                  ),
                ],
              ]),
      ),
    );
  }

  Future<void> _editOutput(BuildContext context, {required PortMap ports, OutputSpec? editing}) async {
    final controller = context.read<CommandsController>();
    final name = TextEditingController(text: editing?.name ?? '');
    final pulse = TextEditingController(text: editing == null || editing.pulseSeconds == 0 ? '' : '${editing.pulseSeconds}');
    final pins = [if (editing != null) editing.pin, ...ports.free]..sort();
    var pin = editing?.pin ?? ports.free.first;
    var low = editing?.activeLow ?? false;
    final saved = await showDialog<bool>(
      context: context,
      builder: (c) => StatefulBuilder(
        builder: (c, set) => AlertDialog(
          title: Text(editing == null ? 'Nova saída' : 'Editar saída'),
          content: SingleChildScrollView(
            child: Column(mainAxisSize: MainAxisSize.min, children: [
              TextField(controller: name, decoration: const InputDecoration(labelText: 'Nome (ex.: Sirene)')),
              DropdownButtonFormField<int>(
                initialValue: pin,
                decoration: const InputDecoration(labelText: 'Porta livre'),
                items: [for (final p in pins) DropdownMenuItem(value: p, child: Text('GPIO $p'))],
                onChanged: (v) => set(() => pin = v ?? pin),
              ),
              SwitchListTile(
                contentPadding: EdgeInsets.zero,
                title: const Text('Liga com nível baixo'),
                subtitle: const Text('Comum em módulos de relé'),
                value: low,
                onChanged: (v) => set(() => low = v),
              ),
              TextField(
                controller: pulse,
                keyboardType: TextInputType.number,
                decoration: const InputDecoration(labelText: 'Desligar sozinha após (s)', hintText: 'vazio = fica ligada'),
              ),
            ]),
          ),
          actions: [
            TextButton(onPressed: () => Navigator.pop(c, false), child: const Text('Cancelar')),
            FilledButton(onPressed: () => Navigator.pop(c, name.text.trim().isNotEmpty), child: const Text('Salvar')),
          ],
        ),
      ),
    );
    if (saved != true) return;
    await controller.saveOutput(
      OutputSpec.named(name.text, pin, activeLow: low, pulseSeconds: int.tryParse(pulse.text.trim()) ?? 0),
      replacing: editing,
    );
  }
}

class _OutputRow extends StatelessWidget {
  const _OutputRow({required this.output, required this.manager, required this.onSwitch, required this.onEdit, required this.onRemove});

  final OutputState output;
  final bool manager;
  final void Function(bool on, int? pulseSeconds) onSwitch;
  final VoidCallback onEdit;
  final VoidCallback onRemove;

  @override
  Widget build(BuildContext context) {
    final o = output.spec;
    return Padding(
      padding: const EdgeInsets.only(top: BoviSpace.md),
      child: Row(children: [
        AnimatedContainer(
          duration: BoviMotion.medium,
          width: 12,
          height: 12,
          decoration: BoxDecoration(shape: BoxShape.circle, color: output.on ? BoviColors.success : BoviColors.textMuted),
        ),
        const SizedBox(width: BoviSpace.md),
        Expanded(
          child: Column(crossAxisAlignment: CrossAxisAlignment.start, children: [
            Text(o.name, style: const TextStyle(fontWeight: FontWeight.w800)),
            Text('GPIO ${o.pin}${o.pulseSeconds > 0 ? ' · ${o.pulseSeconds} s' : ''} · ${o.onCommand}',
                style: const TextStyle(color: BoviColors.textSecondary, fontSize: 11)),
          ]),
        ),
        FilledButton(onPressed: () => onSwitch(true, null), child: const Text('Ligar')),
        const SizedBox(width: 6),
        OutlinedButton(onPressed: () => onSwitch(false, null), child: const Text('Desligar')),
        if (manager)
          PopupMenuButton<String>(
            onSelected: (v) => v == 'edit' ? onEdit() : onRemove(),
            itemBuilder: (_) => const [
              PopupMenuItem(value: 'edit', child: Text('Editar')),
              PopupMenuItem(value: 'remove', child: Text('Remover')),
            ],
          ),
      ]),
    );
  }
}

class _PortChip extends StatelessWidget {
  const _PortChip({required this.label, required this.detail, required this.color});

  final String label;
  final String detail;
  final Color color;

  @override
  Widget build(BuildContext context) => Container(
        padding: const EdgeInsets.symmetric(horizontal: 8, vertical: 4),
        decoration: BoxDecoration(
          color: color.withValues(alpha: 0.12),
          borderRadius: BorderRadius.circular(10),
          border: Border.all(color: color.withValues(alpha: 0.5)),
        ),
        child: Text('$label · $detail', style: TextStyle(color: color, fontSize: 11, fontWeight: FontWeight.w700)),
      );
}
