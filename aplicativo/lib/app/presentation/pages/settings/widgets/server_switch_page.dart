import 'package:app/app/domain/entities/server_presets.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/server_migration.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/bovi_button.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';
import 'package:get_it/get_it.dart';

/// Guided switch to another MQTT server: pick the provider, fill in what its
/// console shows, and follow the boards moving.
class ServerSwitchPage extends StatelessWidget {
  const ServerSwitchPage({super.key});

  @override
  Widget build(BuildContext context) => BlocProvider(
        create: (_) => GetIt.instance<ServerMigration>(),
        child: const _ServerSwitchView(),
      );
}

class _ServerSwitchView extends StatefulWidget {
  const _ServerSwitchView();

  @override
  State<_ServerSwitchView> createState() => _ServerSwitchViewState();
}

class _ServerSwitchViewState extends State<_ServerSwitchView> {
  BrokerPreset _preset = BrokerPreset.emqx;
  final _host = TextEditingController();
  final _port = TextEditingController(text: '8883');
  final _user = TextEditingController();
  final _pass = TextEditingController();
  final _ca = TextEditingController();
  bool _tls = true;
  bool _showPass = false;

  @override
  void dispose() {
    for (final c in [_host, _port, _user, _pass, _ca]) {
      c.dispose();
    }
    super.dispose();
  }

  void _pick(BrokerPreset p) => setState(() {
        _preset = p;
        _port.text = '${p.port}';
        _tls = p.tls;
        if (!p.allowCa) _ca.clear();
      });

  String? get _problem {
    if (_host.text.trim().isEmpty) return 'Informe o endereço';
    final port = int.tryParse(_port.text.trim());
    if (port == null || port <= 0 || port > 65535) return 'Porta inválida';
    if (_user.text.trim().isEmpty) return 'Informe o usuário';
    final ca = _ca.text.trim();
    if (ca.isNotEmpty && (!ca.contains('-----BEGIN CERTIFICATE-----') || ca.length > 3900)) {
      return 'Certificado inválido (PEM com até 3900 caracteres)';
    }
    return null;
  }

  void _start() {
    FocusScope.of(context).unfocus();
    final s = GetIt.instance<SettingsStore>().state;
    context.read<ServerMigration>().run(s.copyWith(
          brokerHost: _host.text.trim(),
          brokerPort: int.parse(_port.text.trim()),
          brokerTls: _tls,
          brokerCa: _tls ? _ca.text.trim() : '',
          brokerPresetId: _preset.id,
          username: _user.text.trim(),
          password: _pass.text,
        ));
  }

  @override
  Widget build(BuildContext context) {
    final m = context.watch<ServerMigration>().state;
    final names = {for (final t in GetIt.instance<HerdSession>().state.trackers) t.id: t.tracker.name};
    final locked = m.running || m.step == MigrationStep.done;
    return PopScope(
      canPop: !m.running,
      child: Scaffold(
        appBar: AppBar(title: const Text('Trocar de servidor'), backgroundColor: BoviColors.background),
        body: ListView(padding: const EdgeInsets.all(BoviSpace.lg), children: [
          const Text('Provedor', style: TextStyle(fontWeight: FontWeight.w800)),
          const SizedBox(height: BoviSpace.sm),
          Wrap(spacing: 8, runSpacing: 8, children: [
            for (final p in BrokerPreset.all)
              ChoiceChip(label: Text(p.name), selected: p.id == _preset.id, onSelected: locked ? null : (_) => _pick(p)),
          ]),
          const SizedBox(height: BoviSpace.md),
          GlassCard(
            child: Column(crossAxisAlignment: CrossAxisAlignment.stretch, children: [
              Text(_preset.help, style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
              const SizedBox(height: BoviSpace.md),
              TextField(
                controller: _host,
                enabled: !locked,
                keyboardType: TextInputType.url,
                onChanged: (_) => setState(() {}),
                decoration: InputDecoration(labelText: 'Endereço', hintText: _preset.hostHint, prefixIcon: const Icon(Icons.dns_rounded)),
              ),
              Row(children: [
                SizedBox(
                  width: 110,
                  child: TextField(
                    controller: _port,
                    enabled: !locked,
                    keyboardType: TextInputType.number,
                    onChanged: (_) => setState(() {}),
                    decoration: const InputDecoration(labelText: 'Porta'),
                  ),
                ),
                const SizedBox(width: BoviSpace.md),
                Expanded(
                  child: SwitchListTile(
                    contentPadding: EdgeInsets.zero,
                    title: const Text('TLS'),
                    subtitle: Text(_tls ? 'Criptografado' : 'Só em rede privada', style: const TextStyle(fontSize: 11)),
                    value: _tls,
                    onChanged: locked || !_preset.allowTlsOff ? null : (v) => setState(() => _tls = v),
                  ),
                ),
              ]),
              TextField(
                controller: _user,
                enabled: !locked,
                onChanged: (_) => setState(() {}),
                decoration: const InputDecoration(labelText: 'Usuário', prefixIcon: Icon(Icons.person_rounded)),
              ),
              TextField(
                controller: _pass,
                enabled: !locked,
                obscureText: !_showPass,
                decoration: InputDecoration(
                  labelText: 'Senha',
                  prefixIcon: const Icon(Icons.key_rounded),
                  suffixIcon: IconButton(
                    onPressed: () => setState(() => _showPass = !_showPass),
                    icon: Icon(_showPass ? Icons.visibility_off_rounded : Icons.visibility_rounded),
                  ),
                ),
              ),
              if (_preset.allowCa && _tls) ...[
                const SizedBox(height: BoviSpace.sm),
                TextField(
                  controller: _ca,
                  enabled: !locked,
                  minLines: 2,
                  maxLines: 5,
                  onChanged: (_) => setState(() {}),
                  style: const TextStyle(fontFamily: 'monospace', fontSize: 11),
                  decoration: const InputDecoration(
                    labelText: 'Certificado raiz (opcional)',
                    hintText: '-----BEGIN CERTIFICATE----- ... (só se o broker usar autoridade própria)',
                  ),
                ),
              ],
            ]),
          ),
          const SizedBox(height: BoviSpace.lg),
          if (m.step == MigrationStep.idle || m.step == MigrationStep.failed)
            BoviButton(
              label: 'TESTAR E TROCAR',
              icon: Icons.swap_horiz_rounded,
              onPressed: _problem == null ? _start : null,
            ),
          if (_problem != null && m.step == MigrationStep.idle)
            Padding(
              padding: const EdgeInsets.only(top: BoviSpace.sm),
              child: Text(_problem!, textAlign: TextAlign.center, style: const TextStyle(color: BoviColors.textMuted, fontSize: 12)),
            ),
          if (m.step != MigrationStep.idle) ...[
            const SizedBox(height: BoviSpace.lg),
            _Progress(state: m, names: names),
          ],
          if (m.step == MigrationStep.done) ...[
            const SizedBox(height: BoviSpace.lg),
            BoviButton(label: 'CONCLUIR', icon: Icons.check_rounded, onPressed: () => Navigator.of(context).pop()),
          ],
          const SizedBox(height: BoviSpace.xl),
          const Text(
            'Como funciona: o app testa o servidor novo, copia o cadastro e a configuração das placas para ele, '
            'envia o novo endereço às placas e espera cada uma conectar lá. Só então o app troca. '
            'Se alguma placa ligada não conseguir, tudo volta ao servidor atual.',
            style: TextStyle(color: BoviColors.textMuted, fontSize: 11),
          ),
        ]),
      ),
    );
  }
}

class _Progress extends StatelessWidget {
  const _Progress({required this.state, required this.names});

  final MigrationState state;
  final Map<String, String> names;

  @override
  Widget build(BuildContext context) {
    final color = switch (state.step) {
      MigrationStep.done => BoviColors.success,
      MigrationStep.failed => BoviColors.danger,
      MigrationStep.rollingBack => BoviColors.warning,
      _ => BoviColors.mint,
    };
    return GlassCard(
      child: Column(crossAxisAlignment: CrossAxisAlignment.stretch, children: [
        Row(children: [
          if (state.running)
            SizedBox(width: 18, height: 18, child: CircularProgressIndicator(strokeWidth: 2, color: color))
          else
            Icon(state.step == MigrationStep.done ? Icons.check_circle_rounded : Icons.error_rounded, color: color),
          const SizedBox(width: BoviSpace.md),
          Expanded(child: Text(state.message, style: TextStyle(color: color, fontWeight: FontWeight.w700))),
        ]),
        if (state.boards.isNotEmpty) ...[
          const SizedBox(height: BoviSpace.md),
          Text(
            '${state.count(BoardMove.arrived)} no servidor novo · ${state.count(BoardMove.waiting)} aguardando · '
            '${state.count(BoardMove.later)} desligada(s) · ${state.count(BoardMove.failed)} com falha',
            style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12),
          ),
          const SizedBox(height: BoviSpace.sm),
          for (final e in state.boards.entries)
            Padding(
              padding: const EdgeInsets.only(top: 4),
              child: Row(children: [
                Icon(
                  switch (e.value) {
                    BoardMove.arrived => Icons.check_circle_rounded,
                    BoardMove.waiting => Icons.hourglass_top_rounded,
                    BoardMove.later => Icons.schedule_rounded,
                    BoardMove.failed => Icons.cancel_rounded,
                  },
                  size: 18,
                  color: switch (e.value) {
                    BoardMove.arrived => BoviColors.success,
                    BoardMove.waiting => BoviColors.warning,
                    BoardMove.later => BoviColors.textMuted,
                    BoardMove.failed => BoviColors.danger,
                  },
                ),
                const SizedBox(width: 8),
                Expanded(child: Text(names[e.key] ?? e.key, style: const TextStyle(fontSize: 13))),
                Text(
                  switch (e.value) {
                    BoardMove.arrived => 'chegou',
                    BoardMove.waiting => 'aguardando',
                    BoardMove.later => 'migra ao voltar',
                    BoardMove.failed => 'não conectou',
                  },
                  style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12),
                ),
              ]),
            ),
        ],
      ]),
    );
  }
}
