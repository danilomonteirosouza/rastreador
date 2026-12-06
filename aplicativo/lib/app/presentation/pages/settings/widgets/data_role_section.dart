import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/entities/server_presets.dart';
import 'package:app/app/presentation/pages/settings/settings_controller.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/bovi_text_field.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:app/app/presentation/shared/widgets/section_header.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Where the shared register lives (MQTT broker or a cloud service). Admin
/// only. Switching copies the whole register to the new place; the boards are
/// not involved (they always talk MQTT).
class DataRoleSection extends StatefulWidget {
  const DataRoleSection({super.key});

  @override
  State<DataRoleSection> createState() => _DataRoleSectionState();
}

class _DataRoleSectionState extends State<DataRoleSection> {
  late final AppSettings _saved = context.read<SettingsStore>().state;
  late final _url = TextEditingController(text: _saved.cloudUrl);
  late final _token = TextEditingController(text: _saved.cloudToken);
  late CloudProvider _provider = _saved.cloudProvider;
  late DataSource _source = _saved.dataSource;
  bool _busy = false;

  @override
  void dispose() {
    _url.dispose();
    _token.dispose();
    super.dispose();
  }

  void _snack(String text, {bool error = false}) => ScaffoldMessenger.of(context)
    ..hideCurrentSnackBar()
    ..showSnackBar(SnackBar(content: Text(text), backgroundColor: error ? BoviColors.danger : BoviColors.surfaceHigh));

  Future<void> _test() async {
    setState(() => _busy = true);
    final r = await context.read<SettingsController>().testCloud(provider: _provider, url: _url.text, token: _token.text);
    if (!mounted) return;
    setState(() => _busy = false);
    switch (r) {
      case Success(:final value):
        _snack('Conectado ao ${_provider.label}: $value registro(s) lá.');
      case Failure(:final message):
        _snack(message, error: true);
    }
  }

  Future<void> _use() async {
    setState(() => _busy = true);
    final r = await context.read<SettingsController>().useDataSource(_source, provider: _provider, url: _url.text, token: _token.text);
    if (!mounted) return;
    setState(() => _busy = false);
    switch (r) {
      case Success():
        _snack(_source == DataSource.cloud ? 'Cadastro copiado e em uso no ${_provider.label}' : 'Cadastro copiado e em uso no MQTT');
      case Failure(:final message):
        _snack(message, error: true);
    }
  }

  @override
  Widget build(BuildContext context) {
    final saved = context.select((SettingsStore s) => s.state);
    final changed = _source != saved.dataSource ||
        (_source == DataSource.cloud &&
            (_provider != saved.cloudProvider || _url.text.trim() != saved.cloudUrl || _token.text.trim() != saved.cloudToken));
    return GlassCard(
      child: Column(crossAxisAlignment: CrossAxisAlignment.stretch, children: [
        const SectionHeader(
          title: 'Onde ficam os dados do rebanho',
          subtitle: 'Animais, áreas, equipes e usuários, compartilhados entre os celulares',
          icon: Icons.cloud_sync_rounded,
        ),
        const SizedBox(height: BoviSpace.md),
        SegmentedButton<DataSource>(
          segments: const [
            ButtonSegment(value: DataSource.mqtt, label: Text('No MQTT'), icon: Icon(Icons.hub_rounded)),
            ButtonSegment(value: DataSource.cloud, label: Text('Nuvem'), icon: Icon(Icons.cloud_rounded)),
          ],
          selected: {_source},
          onSelectionChanged: _busy ? null : (v) => setState(() => _source = v.first),
        ),
        if (_source == DataSource.cloud) ...[
          const SizedBox(height: BoviSpace.md),
          DropdownButtonFormField<CloudProvider>(
            initialValue: _provider,
            decoration: const InputDecoration(labelText: 'Serviço'),
            items: [for (final p in CloudProvider.values) DropdownMenuItem(value: p, child: Text(p.label))],
            onChanged: _busy ? null : (p) => setState(() => _provider = p ?? _provider),
          ),
          const SizedBox(height: BoviSpace.sm),
          Text(_provider.help, style: const TextStyle(color: BoviColors.textSecondary, fontSize: 11.5)),
          const SizedBox(height: BoviSpace.md),
          BoviTextField(controller: _url, label: 'Endereço', hint: _provider.urlHint, icon: Icons.link_rounded, keyboardType: TextInputType.url),
          const SizedBox(height: BoviSpace.sm),
          BoviTextField(controller: _token, label: _provider.keyLabel, icon: Icons.key_rounded, obscure: true),
          const SizedBox(height: BoviSpace.sm),
          Align(
            alignment: Alignment.centerLeft,
            child: TextButton.icon(onPressed: _busy ? null : _test, icon: const Icon(Icons.network_check_rounded), label: const Text('Testar')),
          ),
        ] else
          const Padding(
            padding: EdgeInsets.only(top: BoviSpace.sm),
            child: Text('Padrão: o próprio servidor MQTT guarda o cadastro. Nada a configurar.',
                style: TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
          ),
        if (changed) ...[
          const SizedBox(height: BoviSpace.sm),
          FilledButton.icon(
            onPressed: _busy ? null : _use,
            icon: _busy
                ? const SizedBox(width: 16, height: 16, child: CircularProgressIndicator(strokeWidth: 2))
                : const Icon(Icons.drive_file_move_rounded),
            label: const Text('Copiar o cadastro e usar'),
          ),
        ],
        const SizedBox(height: BoviSpace.sm),
        const Text(
          'As placas não mudam: posições e comandos sempre passam pelo servidor MQTT. A chave fica cifrada no celular.',
          style: TextStyle(color: BoviColors.textMuted, fontSize: 11),
        ),
      ]),
    );
  }
}
