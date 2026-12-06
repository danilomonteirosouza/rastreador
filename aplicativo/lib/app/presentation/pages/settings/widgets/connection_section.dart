import 'package:app/app/domain/entities/server_presets.dart';
import 'package:app/app/presentation/pages/settings/settings_controller.dart';
import 'package:app/app/presentation/pages/settings/widgets/server_switch_page.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/bovi_button.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:app/app/presentation/shared/widgets/section_header.dart';
import 'package:app/app/presentation/shared/widgets/status_pill.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// The MQTT server in use (app and boards), connect/disconnect, and the
/// guided switch to another server (the boards follow over the air).
class ConnectionSection extends StatelessWidget {
  const ConnectionSection({super.key});

  @override
  Widget build(BuildContext context) {
    final link = context.watch<SettingsController>().state;
    final s = context.select((SettingsStore st) => st.state);
    final preset = BrokerPreset.byId(s.brokerPresetId);
    final connected = link == BrokerLinkState.online;
    final connecting = link == BrokerLinkState.connecting;

    Widget line(IconData icon, String text) => Padding(
          padding: const EdgeInsets.only(top: 6),
          child: Row(children: [
            Icon(icon, size: 16, color: BoviColors.textSecondary),
            const SizedBox(width: 8),
            Expanded(child: Text(text, style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12.5))),
          ]),
        );

    return GlassCard(
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.stretch,
        children: [
          SectionHeader(
            title: 'Servidor MQTT',
            subtitle: preset.name,
            icon: Icons.cloud_rounded,
            trailing: switch (link) {
              BrokerLinkState.online => const StatusPill(label: 'ONLINE', color: BoviColors.success),
              BrokerLinkState.connecting => const StatusPill(label: 'CONECTANDO', color: BoviColors.warning),
              BrokerLinkState.offline => const StatusPill(label: 'OFFLINE', color: BoviColors.danger, pulsing: false),
            },
          ),
          const SizedBox(height: BoviSpace.sm),
          line(Icons.dns_rounded, '${s.brokerHost}:${s.brokerPort}'),
          line(s.brokerTls ? Icons.lock_rounded : Icons.lock_open_rounded,
              s.brokerTls ? 'TLS · ${s.brokerCa.isEmpty ? 'autoridades públicas' : 'certificado próprio'}' : 'Sem TLS (rede privada)'),
          line(Icons.person_rounded, 'Usuário ${s.username} · tópicos ${s.topic}/<placa>/...'),
          const SizedBox(height: BoviSpace.lg),
          BoviButton(
            label: connected ? 'DESCONECTAR' : 'CONECTAR',
            icon: connected ? Icons.power_off_rounded : Icons.power_rounded,
            style: connected ? BoviButtonStyle.danger : BoviButtonStyle.gradient,
            loading: connecting,
            onPressed: connecting
                ? () {}
                : connected
                    ? context.read<SettingsController>().disconnect
                    : () => context.read<SettingsController>().connect(s),
          ),
          const SizedBox(height: BoviSpace.md),
          BoviButton(
            label: 'TROCAR DE SERVIDOR',
            icon: Icons.swap_horiz_rounded,
            style: BoviButtonStyle.tonal,
            onPressed: () => Navigator.of(context).push(MaterialPageRoute<void>(
              fullscreenDialog: true,
              builder: (_) => const ServerSwitchPage(),
            )),
          ),
          const SizedBox(height: BoviSpace.sm),
          const Text(
            'A troca leva junto todas as placas, pelo ar: o app só muda depois que elas confirmarem no servidor novo.',
            style: TextStyle(color: BoviColors.textMuted, fontSize: 11),
          ),
        ],
      ),
    );
  }
}
