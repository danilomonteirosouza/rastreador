import 'package:app/app/core/errors/result.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/herd/health_style.dart';
import 'package:app/app/presentation/shared/herd/tracker_form_sheet.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';
import 'package:get_it/get_it.dart';

/// Details and actions of one animal.
Future<void> showTrackerSheet(BuildContext context, String trackerId, {VoidCallback? onFocus}) => showModalBottomSheet<void>(
      context: context,
      isScrollControlled: true,
      backgroundColor: BoviColors.surface,
      shape: const RoundedRectangleBorder(borderRadius: BorderRadius.vertical(top: Radius.circular(BoviRadius.xl))),
      builder: (_) => BlocProvider.value(
        value: GetIt.instance<HerdSession>(),
        child: _TrackerSheet(trackerId: trackerId, onFocus: onFocus),
      ),
    );

class _TrackerSheet extends StatelessWidget {
  const _TrackerSheet({required this.trackerId, this.onFocus});

  final String trackerId;
  final VoidCallback? onFocus;

  Future<void> _command(BuildContext context, String command, String done) async {
    final r = await context.read<HerdSession>().sendCommand(trackerId, command);
    if (!context.mounted) return;
    ScaffoldMessenger.of(context).showSnackBar(SnackBar(
      content: Text(switch (r) { Success() => done, Failure(:final message) => message }),
    ));
  }

  @override
  Widget build(BuildContext context) {
    final view = context.select((HerdSession h) => h.state.byId(trackerId));
    if (view == null) return const SizedBox(height: 120, child: Center(child: Text('Animal removido')));
    final manager = !GetIt.instance<SettingsStore>().state.isEmployee;
    final t = view.tracker;
    final live = view.live;
    final h = view.health;
    Widget row(IconData icon, String label, String value) => Padding(
          padding: const EdgeInsets.symmetric(vertical: 5),
          child: Row(children: [
            Icon(icon, size: 18, color: BoviColors.textSecondary),
            const SizedBox(width: BoviSpace.md),
            Text(label, style: const TextStyle(color: BoviColors.textSecondary)),
            const Spacer(),
            Flexible(child: Text(value, textAlign: TextAlign.end, style: const TextStyle(fontWeight: FontWeight.w700))),
          ]),
        );

    return SafeArea(
      child: SingleChildScrollView(
        padding: const EdgeInsets.fromLTRB(BoviSpace.xl, BoviSpace.md, BoviSpace.xl, BoviSpace.xl),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          mainAxisSize: MainAxisSize.min,
          children: [
            Center(
              child: Container(
                width: 44,
                height: 5,
                decoration: BoxDecoration(color: BoviColors.glassBorder, borderRadius: BorderRadius.circular(8)),
              ),
            ),
            const SizedBox(height: BoviSpace.lg),
            Row(children: [
              Container(width: 18, height: 18, decoration: BoxDecoration(shape: BoxShape.circle, color: BoviColors.herdColor(t.colorIndex))),
              const SizedBox(width: BoviSpace.md),
              Expanded(child: Text(t.name, style: Theme.of(context).textTheme.titleLarge)),
              Container(
                padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 5),
                decoration: BoxDecoration(color: h.color.withValues(alpha: 0.14), borderRadius: BorderRadius.circular(20)),
                child: Row(mainAxisSize: MainAxisSize.min, children: [
                  Icon(h.icon, size: 15, color: h.color),
                  const SizedBox(width: 4),
                  Text(view.statusLabel, style: TextStyle(color: h.color, fontWeight: FontWeight.w800, fontSize: 12)),
                ]),
              ),
            ]),
            const SizedBox(height: BoviSpace.md),
            row(Icons.schedule_rounded, 'Atualizado', timeAgo(live.positionAt)),
            if (live.position != null)
              row(Icons.place_rounded, 'Posição',
                  '${live.position!.latitude.toStringAsFixed(6)}, ${live.position!.longitude.toStringAsFixed(6)}'),
            row(Icons.crop_free_rounded, 'Área',
                view.area == null ? 'sem área' : '${view.area!.name} · raio ${meters(view.area!.radiusMeters)}'),
            if (view.check != null) row(Icons.straighten_rounded, 'Distância do centro', meters(view.check!.distanceMeters)),
            row(Icons.groups_rounded, 'Equipe', view.team?.name ?? 'sem equipe'),
            row(Icons.cell_tower_rounded, 'Rede', live.network.isEmpty ? '—' : live.network),
            row(Icons.memory_rounded, 'Placa', '${t.shortId}${live.info?.firmware.isNotEmpty == true ? ' · fw ${live.info!.firmware}' : ''}'),
            if (view.network != null) ...[
              const SizedBox(height: BoviSpace.md),
              Text('Status da rede · ${timeAgo(view.networkAt)}', style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
              row(Icons.cell_tower_rounded, '4G',
                  view.network!.cellConnected
                      ? '${view.network!.cellName} · ${view.network!.cellApn}${view.network!.cellSignalDbm == null ? '' : ' · ${view.network!.cellSignalDbm} dBm'}'
                      : 'sem conexão${view.network!.cellName.isEmpty ? '' : ' (${view.network!.cellName})'}'),
              row(Icons.wifi_rounded, 'Wi-Fi',
                  '${view.network!.wifiName.isEmpty ? '—' : view.network!.wifiName} · ${view.network!.wifiConnected ? 'conectado' : 'não conectado'}'),
              row(Icons.sms_rounded, 'SMS para', view.network!.smsTo.isEmpty ? 'ninguém' : view.network!.smsTo),
              if (view.network!.broker.isNotEmpty) row(Icons.dns_rounded, 'Servidor', shortHost(view.network!.broker)),
            ],
            if (view.outputs.isNotEmpty) ...[
              const SizedBox(height: BoviSpace.md),
              const Text('Saídas', style: TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
              for (final o in view.outputs)
                SwitchListTile(
                  contentPadding: EdgeInsets.zero,
                  title: Text(o.spec.name, style: const TextStyle(fontWeight: FontWeight.w700)),
                  subtitle: Text('porta ${o.spec.pin}${o.spec.pulseSeconds > 0 ? ' · desliga após ${o.spec.pulseSeconds} s' : ''}',
                      style: const TextStyle(fontSize: 12)),
                  value: o.on,
                  onChanged: (on) => _command(context, on ? o.spec.onCommand : o.spec.offCommand,
                      '${o.spec.name}: comando enviado para ${t.name}'),
                ),
            ],
            const SizedBox(height: BoviSpace.lg),
            Wrap(spacing: BoviSpace.sm, runSpacing: BoviSpace.sm, children: [
              if (onFocus != null && live.position != null)
                ActionChip(avatar: const Icon(Icons.my_location_rounded, size: 18), label: const Text('Ver no mapa'), onPressed: () {
                  Navigator.of(context).pop();
                  onFocus!();
                }),
              ActionChip(
                avatar: const Icon(Icons.network_check_rounded, size: 18),
                label: const Text('Status da rede'),
                onPressed: () => _command(context, 'statusRede', 'Pedido de status enviado'),
              ),
              ActionChip(
                avatar: const Icon(Icons.sms_rounded, size: 18),
                label: const Text('SMS de teste'),
                onPressed: () => _command(context, 'testeSms', 'Pedido de SMS de teste enviado'),
              ),
              if (manager)
                ActionChip(avatar: const Icon(Icons.edit_rounded, size: 18), label: const Text('Editar'), onPressed: () {
                  Navigator.of(context).pop();
                  showTrackerForm(context, view: view);
                }),
              if (manager)
                ActionChip(
                  avatar: const Icon(Icons.delete_outline_rounded, size: 18, color: BoviColors.danger),
                  label: const Text('Remover', style: TextStyle(color: BoviColors.danger)),
                  onPressed: () async {
                    final ok = await showDialog<bool>(
                      context: context,
                      builder: (c) => AlertDialog(
                        title: Text('Remover ${t.name}?'),
                        content: const Text('A placa deixa de aparecer no rebanho até ser adicionada de novo.'),
                        actions: [
                          TextButton(onPressed: () => Navigator.pop(c, false), child: const Text('Cancelar')),
                          TextButton(onPressed: () => Navigator.pop(c, true), child: const Text('Remover')),
                        ],
                      ),
                    );
                    if (ok == true && context.mounted) {
                      Navigator.of(context).pop();
                      await GetIt.instance<HerdSession>().removeTracker(t.id);
                    }
                  },
                ),
            ]),
          ],
        ),
      ),
    );
  }
}
