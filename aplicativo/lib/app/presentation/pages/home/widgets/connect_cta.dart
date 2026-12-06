import 'package:app/app/domain/entities/connection_status.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:app/app/presentation/shared/animations/bovi_lottie.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/bovi_button.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';
import 'package:get_it/get_it.dart';

/// "Not connected" card with the animated radar; connects with the saved
/// server (any profile: the profile itself only arrives once connected).
class ConnectCta extends StatelessWidget {
  const ConnectCta({super.key});

  @override
  Widget build(BuildContext context) {
    final connecting = context.select((TelemetrySession t) => t.state.status == ConnectionStatus.connecting);
    return Container(
      padding: const EdgeInsets.all(BoviSpace.lg),
      decoration: BoxDecoration(
        borderRadius: BorderRadius.circular(BoviRadius.md),
        gradient: LinearGradient(
            colors: [BoviColors.mint.withValues(alpha: 0.14), BoviColors.violet.withValues(alpha: 0.14)]),
        border: Border.all(color: BoviColors.mint.withValues(alpha: 0.3)),
      ),
      child: Row(
        children: [
          const BoviLottie(BoviAnimation.radar, size: 64),
          const SizedBox(width: BoviSpace.md),
          Expanded(
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                const Text('Sem conexão', style: TextStyle(fontWeight: FontWeight.w800, fontSize: 15)),
                const SizedBox(height: 2),
                const Text('Conecte ao broker para receber as posições.',
                    style: TextStyle(color: BoviColors.textSecondary, fontSize: 12.5)),
                const SizedBox(height: BoviSpace.sm),
                SizedBox(
                  width: 150,
                  child: BoviButton(
                    label: 'Conectar',
                    icon: Icons.power_rounded,
                    height: 40,
                    loading: connecting,
                    onPressed: connecting
                        ? () {}
                        : () => context.read<TelemetrySession>().connect(GetIt.instance<SettingsStore>().state.brokerConfig),
                  ),
                ),
              ],
            ),
          ),
        ],
      ),
    );
  }
}
