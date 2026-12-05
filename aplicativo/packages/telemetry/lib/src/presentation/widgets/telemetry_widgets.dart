import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

import '../bloc/telemetry_bloc.dart';

/// Selo ONLINE/OFFLINE da conexão com o broker.
class TelemetryStatusChip extends StatelessWidget {
  const TelemetryStatusChip({super.key});

  @override
  Widget build(BuildContext context) {
    final online = context.select((TelemetryBloc b) => b.state.status.isConnected);
    final color = online ? Colors.green : Colors.red;
    return Container(
      padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 4),
      decoration: BoxDecoration(
        color: color.withValues(alpha: 0.1),
        borderRadius: BorderRadius.circular(10),
      ),
      child: Text(
        online ? 'ONLINE' : 'OFFLINE',
        style: TextStyle(color: color, fontSize: 10, fontWeight: FontWeight.bold),
      ),
    );
  }
}

/// Latitude e longitude da última posição recebida.
class PositionReadout extends StatelessWidget {
  const PositionReadout({super.key});

  @override
  Widget build(BuildContext context) {
    final position = context.select((TelemetryBloc b) => b.state.lastPosition);
    return Row(
      children: [
        _CoordinateItem(label: 'LATITUDE', value: (position?.latitude ?? 0).toStringAsFixed(7)),
        const SizedBox(width: 28),
        _CoordinateItem(label: 'LONGITUDE', value: (position?.longitude ?? 0).toStringAsFixed(7)),
      ],
    );
  }
}

class _CoordinateItem extends StatelessWidget {
  const _CoordinateItem({required this.label, required this.value});

  final String label;
  final String value;

  @override
  Widget build(BuildContext context) => Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          Text(label, style: const TextStyle(color: Colors.white38, fontSize: 10, fontWeight: FontWeight.bold)),
          Text(value, style: const TextStyle(fontFamily: 'monospace', fontSize: 22, color: Colors.white)),
        ],
      );
}

/// Texto da última mensagem recebida, como chegou do broker.
class RawMessageLine extends StatelessWidget {
  const RawMessageLine({super.key});

  @override
  Widget build(BuildContext context) {
    final raw = context.select((TelemetryBloc b) => b.state.lastRaw);
    return Text(
      'MENSAGEM BRUTA: ${raw ?? 'Aguardando telemetria...'}',
      maxLines: 2,
      overflow: TextOverflow.ellipsis,
      style: const TextStyle(color: Colors.white24, fontSize: 9, fontStyle: FontStyle.italic),
    );
  }
}
