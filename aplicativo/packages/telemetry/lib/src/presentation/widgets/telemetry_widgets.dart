import 'dart:async';

import 'package:bovitrace_ui/bovitrace_ui.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

import '../../domain/entities/connection_status.dart';
import '../bloc/telemetry_bloc.dart';

/// Estado da conexão com o broker: ONLINE (pulsando), CONECTANDO ou OFFLINE.
class TelemetryStatusPill extends StatelessWidget {
  const TelemetryStatusPill({super.key});

  @override
  Widget build(BuildContext context) {
    final status = context.select((TelemetryBloc b) => b.state.status);
    return switch (status) {
      ConnectionStatus.connected => const StatusPill(label: 'ONLINE', color: BoviColors.success),
      ConnectionStatus.connecting => const StatusPill(label: 'CONECTANDO', color: BoviColors.warning),
      ConnectionStatus.disconnected => const StatusPill(label: 'OFFLINE', color: BoviColors.danger, pulsing: false),
    };
  }
}

/// Latitude e longitude da última posição, em blocos.
class PositionTiles extends StatelessWidget {
  const PositionTiles({super.key});

  @override
  Widget build(BuildContext context) {
    final p = context.select((TelemetryBloc b) => b.state.lastPosition);
    return Row(
      children: [
        Expanded(
          child: StatTile(
            label: 'Latitude',
            value: p == null ? '—' : p.latitude.toStringAsFixed(6),
            icon: Icons.swap_vert_rounded,
            monospace: true,
          ),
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

/// "Atualizado há 12 s" – atualiza a cada segundo.
class LastUpdateLabel extends StatefulWidget {
  const LastUpdateLabel({super.key});

  @override
  State<LastUpdateLabel> createState() => _LastUpdateLabelState();
}

class _LastUpdateLabelState extends State<LastUpdateLabel> {
  late final Timer _timer = Timer.periodic(const Duration(seconds: 1), (_) => setState(() {}));

  @override
  void dispose() {
    _timer.cancel();
    super.dispose();
  }

  static String _ago(Duration d) {
    if (d.inSeconds < 5) return 'agora';
    if (d.inSeconds < 60) return 'há ${d.inSeconds} s';
    if (d.inMinutes < 60) return 'há ${d.inMinutes} min';
    return 'há ${d.inHours} h';
  }

  @override
  Widget build(BuildContext context) {
    final at = context.select((TelemetryBloc b) => b.state.lastPositionAt);
    final text = at == null ? 'Aguardando a primeira posição' : 'Atualizado ${_ago(DateTime.now().difference(at))}';
    return Row(
      mainAxisSize: MainAxisSize.min,
      children: [
        Icon(at == null ? Icons.hourglass_empty_rounded : Icons.schedule_rounded,
            size: 14, color: BoviColors.textSecondary),
        const SizedBox(width: 6),
        Text(text, style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12.5)),
      ],
    );
  }
}

/// Última mensagem recebida, como chegou do broker.
class RawMessageLine extends StatelessWidget {
  const RawMessageLine({super.key});

  @override
  Widget build(BuildContext context) {
    final raw = context.select((TelemetryBloc b) => b.state.lastRaw);
    return Container(
      width: double.infinity,
      padding: const EdgeInsets.symmetric(horizontal: BoviSpace.md, vertical: BoviSpace.sm + 2),
      decoration: BoxDecoration(
        color: Colors.black.withValues(alpha: 0.25),
        borderRadius: BorderRadius.circular(BoviRadius.sm),
      ),
      child: Row(
        children: [
          const Icon(Icons.terminal_rounded, size: 14, color: BoviColors.textMuted),
          const SizedBox(width: BoviSpace.sm),
          Expanded(
            child: AnimatedSwitcher(
              duration: BoviMotion.medium,
              child: Text(
                raw ?? 'Nenhuma mensagem recebida',
                key: ValueKey(raw),
                maxLines: 1,
                overflow: TextOverflow.ellipsis,
                style: const TextStyle(fontFamily: 'monospace', fontSize: 11.5, color: BoviColors.textSecondary),
              ),
            ),
          ),
        ],
      ),
    );
  }
}
