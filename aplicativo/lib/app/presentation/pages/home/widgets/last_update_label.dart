import 'dart:async';

import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// "Atualizado há 12 s" – refreshed every second.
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
    final at = context.select((TelemetrySession t) => t.state.lastPositionAt);
    final text = at == null ? 'Aguardando a primeira posição' : 'Atualizado ${_ago(DateTime.now().difference(at))}';
    return Row(
      mainAxisSize: MainAxisSize.min,
      children: [
        Icon(at == null ? Icons.hourglass_empty_rounded : Icons.schedule_rounded, size: 14, color: BoviColors.textSecondary),
        const SizedBox(width: 6),
        Text(text, style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12.5)),
      ],
    );
  }
}
