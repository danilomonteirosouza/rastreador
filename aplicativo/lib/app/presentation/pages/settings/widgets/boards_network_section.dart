import 'package:app/app/domain/usecases/telemetry/device_outputs.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/bovi_button.dart';
import 'package:app/app/presentation/shared/widgets/bovi_text_field.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:app/app/presentation/shared/widgets/section_header.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';
import 'package:get_it/get_it.dart';

/// Network of the boards (Wi-Fi and APN), sent over the air to every animal;
/// each board confirms or rolls back by itself. The MQTT server is changed
/// only with "Trocar de servidor" (app and boards together).
class BoardsNetworkSection extends StatefulWidget {
  const BoardsNetworkSection({super.key});

  @override
  State<BoardsNetworkSection> createState() => _BoardsNetworkSectionState();
}

class _BoardsNetworkSectionState extends State<BoardsNetworkSection> {
  final _ssid = TextEditingController();
  final _wifiPass = TextEditingController();
  final _apn = TextEditingController();
  bool _sendWifi = true, _sendApn = false, _sending = false;

  @override
  void dispose() {
    for (final c in [_ssid, _wifiPass, _apn]) {
      c.dispose();
    }
    super.dispose();
  }

  Future<void> _apply() async {
    setState(() => _sending = true);
    await GetIt.instance<HerdSession>().pushNetworkSetup(NetworkSetup(
      wifiSsid: _sendWifi ? _ssid.text.trim() : null,
      wifiPass: _sendWifi ? _wifiPass.text : null,
      apn: _sendApn ? _apn.text.trim() : null,
    ));
    if (mounted) setState(() => _sending = false);
  }

  @override
  Widget build(BuildContext context) {
    final herd = context.watch<HerdSession>().state;
    final manager = !context.select((SettingsStore s) => s.state.isEmployee);
    Widget toggle(String label, bool value, ValueChanged<bool> onChanged) => SwitchListTile(
          contentPadding: EdgeInsets.zero,
          dense: true,
          title: Text(label, style: const TextStyle(fontWeight: FontWeight.w700)),
          value: value,
          onChanged: manager ? onChanged : null,
        );
    String statusText(String s) => switch (s) {
          'enviado' => 'aguardando a placa',
          'applying' => 'aplicando…',
          'ok' => 'aplicado',
          'rolled_back' => 'revertido',
          _ => s,
        };
    Color statusColor(String s) => switch (s) {
          'ok' => BoviColors.success,
          'rolled_back' || 'failed' => BoviColors.danger,
          _ => BoviColors.warning,
        };

    return Column(children: [
      GlassCard(
        child: Column(crossAxisAlignment: CrossAxisAlignment.stretch, children: [
          SectionHeader(
            title: 'Rede das placas',
            subtitle: 'Enviada pelo ar para ${herd.trackers.length} placa(s) – sem tocar no animal',
            icon: Icons.settings_input_antenna_rounded,
          ),
          toggle('Wi-Fi reserva', _sendWifi, (v) => setState(() => _sendWifi = v)),
          if (_sendWifi)
            Row(children: [
              Expanded(child: BoviTextField(controller: _ssid, label: 'Nome da rede', icon: Icons.wifi_rounded)),
              const SizedBox(width: BoviSpace.sm),
              Expanded(child: BoviTextField(controller: _wifiPass, label: 'Senha', icon: Icons.key_rounded, obscure: true)),
            ]),
          toggle('APN do chip (vazio = automática)', _sendApn, (v) => setState(() => _sendApn = v)),
          if (_sendApn) BoviTextField(controller: _apn, label: 'APN (ex.: zap.vivo.com.br)', icon: Icons.sim_card_rounded),
          const Padding(
            padding: EdgeInsets.symmetric(vertical: BoviSpace.sm),
            child: Text('Para trocar o servidor MQTT, use a aba Servidor › Trocar de servidor: o app e as placas mudam juntos.',
                style: TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
          ),
          const SizedBox(height: BoviSpace.md),
          BoviButton(
            label: 'APLICAR EM ${herd.trackers.length} PLACA(S)',
            icon: Icons.send_rounded,
            loading: _sending,
            onPressed: manager && herd.trackers.isNotEmpty && (_sendWifi || _sendApn) ? _apply : null,
          ),
        ]),
      ),
      if (herd.setup.isNotEmpty) ...[
        const SizedBox(height: BoviSpace.lg),
        GlassCard(
          child: Column(crossAxisAlignment: CrossAxisAlignment.stretch, children: [
            const SectionHeader(title: 'Situação por placa', icon: Icons.fact_check_rounded),
            for (final e in herd.setup.entries)
              Padding(
                padding: const EdgeInsets.symmetric(vertical: 4),
                child: Row(children: [
                  Expanded(child: Text(herd.byId(e.key)?.tracker.name ?? e.key, style: const TextStyle(fontWeight: FontWeight.w700))),
                  Text(statusText(e.value), style: TextStyle(color: statusColor(e.value), fontWeight: FontWeight.w700)),
                ]),
              ),
          ]),
        ),
      ],
    ]);
  }
}
