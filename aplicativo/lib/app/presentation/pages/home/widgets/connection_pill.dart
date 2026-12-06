import 'package:app/app/domain/entities/connection_status.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/status_pill.dart';
import 'package:flutter/widgets.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// ONLINE (pulsing) / CONECTANDO / OFFLINE.
class ConnectionPill extends StatelessWidget {
  const ConnectionPill({super.key});

  @override
  Widget build(BuildContext context) {
    final status = context.select((TelemetrySession t) => t.state.status);
    return switch (status) {
      ConnectionStatus.connected => const StatusPill(label: 'ONLINE', color: BoviColors.success),
      ConnectionStatus.connecting => const StatusPill(label: 'CONECTANDO', color: BoviColors.warning),
      ConnectionStatus.disconnected => const StatusPill(label: 'OFFLINE', color: BoviColors.danger, pulsing: false),
    };
  }
}
