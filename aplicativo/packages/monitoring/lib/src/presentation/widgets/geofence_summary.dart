import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

import '../bloc/monitoring_bloc.dart';

/// Raio e centro da cerca virtual.
class GeofenceSummary extends StatelessWidget {
  const GeofenceSummary({super.key});

  @override
  Widget build(BuildContext context) {
    final state = context.watch<MonitoringBloc>().state;
    final center = state.center;
    return Column(
      crossAxisAlignment: CrossAxisAlignment.start,
      children: [
        Text(
          'RAIO: ${state.radiusMeters.toStringAsFixed(0)} m',
          style: const TextStyle(color: Colors.white70, fontSize: 12, fontWeight: FontWeight.w600),
        ),
        Text(
          center == null
              ? 'CENTRO: não definido'
              : 'CENTRO: ${center.latitude.toStringAsFixed(5)}, ${center.longitude.toStringAsFixed(5)}',
          style: const TextStyle(color: Colors.white54, fontSize: 11),
        ),
      ],
    );
  }
}
