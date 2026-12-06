import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Latest message exactly as received from the broker.
class RawMessageLine extends StatelessWidget {
  const RawMessageLine({super.key});

  @override
  Widget build(BuildContext context) {
    final raw = context.select((TelemetrySession t) => t.state.lastRaw);
    return Container(
      width: double.infinity,
      padding: const EdgeInsets.symmetric(horizontal: BoviSpace.md, vertical: BoviSpace.sm + 2),
      decoration: BoxDecoration(color: Colors.black.withValues(alpha: 0.25), borderRadius: BorderRadius.circular(BoviRadius.sm)),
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
