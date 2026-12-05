import 'package:bovitrace_ui/bovitrace_ui.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

import '../../domain/app_settings.dart';
import '../cubit/settings_cubit.dart';

/// Opção de serviço de mapa exibida na lista (o módulo de configurações não
/// conhece o módulo de mapas; o shell informa as opções).
class MapProviderOption {
  const MapProviderOption({required this.id, required this.label, this.description = '', this.enabled = true});

  final String id;
  final String label;
  final String description;
  final bool enabled;
}

/// Estado do link com o broker, como a tela de configurações o exibe.
enum BrokerLinkState { offline, connecting, online }

/// Tela de configurações em seções: conexão, cerca virtual, alertas, mapa e conta.
///
/// * Raio, telefone e mapa são salvos na hora.
/// * Os dados do broker exigem reconectar (botão RECONECTAR quando alterados).
/// As ações de conexão e de cerca são delegadas ao shell por callbacks.
class SettingsPage extends StatefulWidget {
  const SettingsPage({
    super.key,
    required this.connection,
    required this.initialConnection,
    required this.mapOptions,
    required this.onConnect,
    required this.onDisconnect,
    required this.onUseCurrentPositionAsCenter,
    this.accountSection,
  });

  /// Estado da conexão com o broker (atualiza os botões).
  final Stream<BrokerLinkState> connection;
  final BrokerLinkState initialConnection;
  final List<MapProviderOption> mapOptions;
  final ValueChanged<AppSettings> onConnect;
  final VoidCallback onDisconnect;
  final VoidCallback onUseCurrentPositionAsCenter;

  /// Seção da conta (fornecida pelo shell).
  final Widget? accountSection;

  @override
  State<SettingsPage> createState() => _SettingsPageState();
}

class _SettingsPageState extends State<SettingsPage> {
  late final AppSettings _initial = context.read<SettingsCubit>().state.settings;
  late final _host = TextEditingController(text: _initial.brokerHost);
  late final _user = TextEditingController(text: _initial.username);
  late final _pass = TextEditingController(text: _initial.password);
  late final _topic = TextEditingController(text: _initial.topic);
  late final _phone = TextEditingController(text: _initial.alertPhone);
  late double _radius = _initial.radiusMeters.clamp(50, 5000).toDouble();
  late AppSettings _connected = _initial;

  @override
  void initState() {
    super.initState();
    for (final c in [_host, _user, _pass, _topic]) {
      c.addListener(() => setState(() {}));
    }
  }

  @override
  void dispose() {
    for (final c in [_host, _user, _pass, _topic, _phone]) {
      c.dispose();
    }
    super.dispose();
  }

  SettingsCubit get _cubit => context.read<SettingsCubit>();

  bool get _brokerChanged =>
      _host.text.trim() != _connected.brokerHost ||
      _user.text.trim() != _connected.username ||
      _pass.text.trim() != _connected.password ||
      _topic.text.trim() != _connected.topic;

  AppSettings _draft() => _cubit.state.settings.copyWith(
        brokerHost: _host.text.trim(),
        username: _user.text.trim(),
        password: _pass.text.trim(),
        topic: _topic.text.trim(),
        radiusMeters: _radius,
        alertPhone: _phone.text.trim(),
      );

  Future<void> _connect() async {
    FocusScope.of(context).unfocus();
    final applied = await _cubit.apply(_draft());
    if (!mounted) return;
    setState(() => _connected = applied);
    widget.onConnect(applied);
  }

  Future<void> _saveRadius(double value) => _cubit.apply(_cubit.state.settings.copyWith(radiusMeters: value));

  Future<void> _savePhone() => _cubit.apply(_cubit.state.settings.copyWith(alertPhone: _phone.text.trim()));

  @override
  Widget build(BuildContext context) {
    final text = Theme.of(context).textTheme;
    var index = 0;
    Widget enter(Widget child) => child
        .animate()
        .fadeIn(duration: BoviMotion.slow, delay: BoviMotion.stagger * index++)
        .slideY(begin: 0.08, curve: BoviMotion.emphasized);

    return Scaffold(
      body: AuroraBackground(
        intensity: 0.55,
        child: SafeArea(
          child: CustomScrollView(
            physics: const BouncingScrollPhysics(),
            slivers: [
              SliverPadding(
                padding: const EdgeInsets.fromLTRB(BoviSpace.xl, BoviSpace.lg, BoviSpace.xl, 0),
                sliver: SliverToBoxAdapter(
                  child: Row(
                    children: [
                      Pressable(
                        onTap: () => Navigator.of(context).pop(),
                        child: const GlassCard(
                          padding: EdgeInsets.all(BoviSpace.md),
                          radius: 16,
                          child: Icon(Icons.arrow_back_rounded, color: BoviColors.textPrimary),
                        ),
                      ),
                      const SizedBox(width: BoviSpace.lg),
                      Text('Configurações', style: text.headlineSmall),
                    ],
                  ),
                ),
              ),
              SliverPadding(
                padding: const EdgeInsets.all(BoviSpace.xl),
                sliver: SliverList.list(children: [
                  enter(_connectionSection()),
                  const SizedBox(height: BoviSpace.lg),
                  enter(_geofenceSection()),
                  const SizedBox(height: BoviSpace.lg),
                  enter(_alertSection()),
                  const SizedBox(height: BoviSpace.lg),
                  enter(_mapSection()),
                  if (widget.accountSection != null) ...[
                    const SizedBox(height: BoviSpace.lg),
                    enter(widget.accountSection!),
                  ],
                  const SizedBox(height: BoviSpace.xxl),
                ]),
              ),
            ],
          ),
        ),
      ),
    );
  }

  Widget _connectionSection() {
    return GlassCard(
      child: StreamBuilder<BrokerLinkState>(
        stream: widget.connection,
        initialData: widget.initialConnection,
        builder: (context, snap) {
          final link = snap.data ?? BrokerLinkState.offline;
          final connected = link == BrokerLinkState.online;
          final connecting = link == BrokerLinkState.connecting;
          // Conectar só quando desconectado; conectado, só é possível desconectar.
          final canConnect = link == BrokerLinkState.offline;
          final editable = link == BrokerLinkState.offline;
          return Column(
            crossAxisAlignment: CrossAxisAlignment.stretch,
            children: [
              SectionHeader(
                title: 'Conexão',
                subtitle: 'Broker MQTT que recebe as posições',
                icon: Icons.cloud_rounded,
                trailing: switch (link) {
                  BrokerLinkState.online => const StatusPill(label: 'ONLINE', color: BoviColors.success),
                  BrokerLinkState.connecting => const StatusPill(label: 'CONECTANDO', color: BoviColors.warning),
                  BrokerLinkState.offline =>
                    const StatusPill(label: 'OFFLINE', color: BoviColors.danger, pulsing: false),
                },
              ),
              const SizedBox(height: BoviSpace.lg),
              BoviTextField(controller: _host, label: 'Endereço do broker', icon: Icons.dns_rounded,
                  keyboardType: TextInputType.url, enabled: editable),
              const SizedBox(height: BoviSpace.md),
              Row(
                children: [
                  Expanded(
                      child: BoviTextField(
                          controller: _user, label: 'Usuário', icon: Icons.person_rounded, enabled: editable)),
                  const SizedBox(width: BoviSpace.md),
                  Expanded(
                      child: BoviTextField(
                          controller: _topic, label: 'Tópico', icon: Icons.sensors_rounded, enabled: editable)),
                ],
              ),
              const SizedBox(height: BoviSpace.md),
              BoviTextField(
                  controller: _pass, label: 'Senha do broker', icon: Icons.key_rounded, obscure: true, enabled: editable),
              const SizedBox(height: BoviSpace.lg),
              BoviButton(
                label: connected ? 'CONECTADO' : (_brokerChanged ? 'SALVAR E CONECTAR' : 'CONECTAR'),
                icon: connected ? Icons.check_circle_rounded : Icons.power_rounded,
                loading: connecting,
                // Bloqueado enquanto conecta (com carregamento) e quando já conectado.
                onPressed: canConnect ? _connect : (connecting ? () {} : null),
              ),
              AnimatedSize(
                duration: BoviMotion.medium,
                child: connecting || connected
                    ? Padding(
                        padding: const EdgeInsets.only(top: BoviSpace.sm),
                        child: Text(connecting ? 'Conectando ao broker…' : 'Para alterar a conexão, desconecte primeiro.',
                            textAlign: TextAlign.center,
                            style: TextStyle(
                                color: connecting ? BoviColors.warning : BoviColors.textSecondary, fontSize: 12.5)),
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
                          onPressed: widget.onDisconnect,
                        ),
                      )
                    : const SizedBox(width: double.infinity),
              ),
            ],
          );
        },
      ),
    );
  }

  Widget _geofenceSection() {
    final label = _radius >= 1000 ? '${(_radius / 1000).toStringAsFixed(2)} km' : '${_radius.toStringAsFixed(0)} m';
    return GlassCard(
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.stretch,
        children: [
          const SectionHeader(
            title: 'Cerca virtual',
            subtitle: 'Área em que o animal pode circular',
            icon: Icons.radar_rounded,
          ),
          const SizedBox(height: BoviSpace.lg),
          Row(
            children: [
              const Text('Raio', style: TextStyle(color: BoviColors.textSecondary)),
              const Spacer(),
              AnimatedSwitcher(
                duration: BoviMotion.fast,
                child: Text(label,
                    key: ValueKey(label),
                    style: const TextStyle(fontWeight: FontWeight.w800, fontSize: 18, color: BoviColors.mint)),
              ),
            ],
          ),
          Slider(
            value: _radius,
            min: 50,
            max: 5000,
            divisions: 99,
            onChanged: (v) => setState(() => _radius = v),
            onChangeEnd: _saveRadius,
          ),
          const SizedBox(height: BoviSpace.sm),
          BoviButton(
            label: 'Usar posição atual como centro',
            icon: Icons.my_location_rounded,
            style: BoviButtonStyle.tonal,
            onPressed: () {
              Navigator.of(context).pop();
              widget.onUseCurrentPositionAsCenter();
            },
          ),
        ],
      ),
    );
  }

  Widget _alertSection() {
    return GlassCard(
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.stretch,
        children: [
          const SectionHeader(
            title: 'Alertas',
            subtitle: 'WhatsApp que recebe saída da área e falta de sinal',
            icon: Icons.notifications_active_rounded,
          ),
          const SizedBox(height: BoviSpace.lg),
          Focus(
            onFocusChange: (focused) {
              if (!focused) _savePhone();
            },
            child: BoviTextField(
              controller: _phone,
              label: 'Telefone com DDI e DDD',
              hint: '5581999999999',
              icon: Icons.phone_iphone_rounded,
              keyboardType: TextInputType.phone,
              textInputAction: TextInputAction.done,
              onSubmitted: (_) => _savePhone(),
            ),
          ),
        ],
      ),
    );
  }

  Widget _mapSection() {
    final selected = context.select((SettingsCubit c) => c.state.settings.mapProviderId);
    return GlassCard(
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.stretch,
        children: [
          const SectionHeader(title: 'Mapa', subtitle: 'Serviço usado para desenhar o mapa', icon: Icons.map_rounded),
          const SizedBox(height: BoviSpace.lg),
          for (final option in widget.mapOptions) ...[
            _MapOptionTile(
              option: option,
              selected: option.id == selected,
              onTap: option.enabled ? () => _cubit.selectMapProvider(option.id) : null,
            ),
            const SizedBox(height: BoviSpace.sm),
          ],
        ],
      ),
    );
  }
}

class _MapOptionTile extends StatelessWidget {
  const _MapOptionTile({required this.option, required this.selected, this.onTap});

  final MapProviderOption option;
  final bool selected;
  final VoidCallback? onTap;

  @override
  Widget build(BuildContext context) {
    return Pressable(
      onTap: onTap,
      child: AnimatedContainer(
        duration: BoviMotion.medium,
        curve: BoviMotion.emphasized,
        padding: const EdgeInsets.all(BoviSpace.md + 2),
        decoration: BoxDecoration(
          borderRadius: BorderRadius.circular(BoviRadius.md),
          color: selected ? BoviColors.mint.withValues(alpha: 0.10) : BoviColors.surfaceHigh.withValues(alpha: 0.5),
          border: Border.all(color: selected ? BoviColors.mint : BoviColors.glassBorder, width: selected ? 1.6 : 1),
        ),
        child: Row(
          children: [
            Icon(Icons.layers_rounded, color: selected ? BoviColors.mint : BoviColors.textSecondary),
            const SizedBox(width: BoviSpace.md),
            Expanded(
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Text(option.label, style: const TextStyle(fontWeight: FontWeight.w700)),
                  if (option.description.isNotEmpty)
                    Text(option.description, style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
                ],
              ),
            ),
            AnimatedScale(
              scale: selected ? 1 : 0,
              duration: BoviMotion.medium,
              curve: Curves.easeOutBack,
              child: const Icon(Icons.check_circle_rounded, color: BoviColors.mint),
            ),
          ],
        ),
      ),
    );
  }
}
