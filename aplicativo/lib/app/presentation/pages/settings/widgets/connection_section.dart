import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/presentation/pages/settings/settings_controller.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/bovi_button.dart';
import 'package:app/app/presentation/shared/widgets/bovi_text_field.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:app/app/presentation/shared/widgets/section_header.dart';
import 'package:app/app/presentation/shared/widgets/status_pill.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Broker connection: fields, state, connect (only when offline) and disconnect.
class ConnectionSection extends StatefulWidget {
  const ConnectionSection({super.key});

  @override
  State<ConnectionSection> createState() => _ConnectionSectionState();
}

class _ConnectionSectionState extends State<ConnectionSection> {
  late final AppSettings _initial = context.read<SettingsStore>().state;
  late final _host = TextEditingController(text: _initial.brokerHost);
  late final _user = TextEditingController(text: _initial.username);
  late final _pass = TextEditingController(text: _initial.password);
  late final _topic = TextEditingController(text: _initial.topic);

  @override
  void initState() {
    super.initState();
    for (final c in [_host, _user, _pass, _topic]) {
      c.addListener(() => setState(() {}));
    }
  }

  @override
  void dispose() {
    for (final c in [_host, _user, _pass, _topic]) {
      c.dispose();
    }
    super.dispose();
  }

  bool _changed(AppSettings saved) =>
      _host.text.trim() != saved.brokerHost ||
      _user.text.trim() != saved.username ||
      _pass.text.trim() != saved.password ||
      _topic.text.trim() != saved.topic;

  void _connect() {
    FocusScope.of(context).unfocus();
    final draft = context.read<SettingsStore>().state.copyWith(
          brokerHost: _host.text.trim(),
          username: _user.text.trim(),
          password: _pass.text.trim(),
          topic: _topic.text.trim(),
        );
    context.read<SettingsController>().connect(draft);
  }

  @override
  Widget build(BuildContext context) {
    final link = context.watch<SettingsController>().state;
    final saved = context.select((SettingsStore s) => s.state);
    final connected = link == BrokerLinkState.online;
    final connecting = link == BrokerLinkState.connecting;
    final editable = link == BrokerLinkState.offline;
    final changed = _changed(saved);

    return GlassCard(
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.stretch,
        children: [
          SectionHeader(
            title: 'Conexão',
            subtitle: 'Broker MQTT que recebe as posições',
            icon: Icons.cloud_rounded,
            trailing: switch (link) {
              BrokerLinkState.online => const StatusPill(label: 'ONLINE', color: BoviColors.success),
              BrokerLinkState.connecting => const StatusPill(label: 'CONECTANDO', color: BoviColors.warning),
              BrokerLinkState.offline => const StatusPill(label: 'OFFLINE', color: BoviColors.danger, pulsing: false),
            },
          ),
          const SizedBox(height: BoviSpace.lg),
          BoviTextField(
              controller: _host, label: 'Endereço do broker', icon: Icons.dns_rounded, keyboardType: TextInputType.url, enabled: editable),
          const SizedBox(height: BoviSpace.md),
          Row(
            children: [
              Expanded(child: BoviTextField(controller: _user, label: 'Usuário', icon: Icons.person_rounded, enabled: editable)),
              const SizedBox(width: BoviSpace.md),
              Expanded(child: BoviTextField(controller: _topic, label: 'Tópico', icon: Icons.sensors_rounded, enabled: editable)),
            ],
          ),
          const SizedBox(height: BoviSpace.md),
          BoviTextField(controller: _pass, label: 'Senha do broker', icon: Icons.key_rounded, obscure: true, enabled: editable),
          const SizedBox(height: BoviSpace.lg),
          BoviButton(
            label: connected ? 'CONECTADO' : (changed ? 'SALVAR E CONECTAR' : 'CONECTAR'),
            icon: connected ? Icons.check_circle_rounded : Icons.power_rounded,
            loading: connecting,
            // Blocked while connecting (spinner) and once connected.
            onPressed: editable ? _connect : (connecting ? () {} : null),
          ),
          AnimatedSize(
            duration: BoviMotion.medium,
            child: connecting || connected
                ? Padding(
                    padding: const EdgeInsets.only(top: BoviSpace.sm),
                    child: Text(
                      connecting ? 'Conectando ao broker…' : 'Para alterar a conexão, desconecte primeiro.',
                      textAlign: TextAlign.center,
                      style: TextStyle(color: connecting ? BoviColors.warning : BoviColors.textSecondary, fontSize: 12.5),
                    ),
                  )
                : const SizedBox(width: double.infinity),
          ),
          AnimatedSize(
            duration: BoviMotion.medium,
            curve: BoviMotion.emphasized,
            child: connected
                ? Padding(
                    padding: const EdgeInsets.only(top: BoviSpace.md),
                    child: BoviButton(
                      label: 'DESCONECTAR',
                      icon: Icons.power_off_rounded,
                      style: BoviButtonStyle.danger,
                      onPressed: context.read<SettingsController>().disconnect,
                    ),
                  )
                : const SizedBox(width: double.infinity),
          ),
        ],
      ),
    );
  }
}
