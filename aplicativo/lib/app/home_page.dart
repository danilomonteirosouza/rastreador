import 'dart:async';

import 'package:bovitrace_auth/bovitrace_auth.dart';
import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:bovitrace_map_kit/bovitrace_map_kit.dart';
import 'package:bovitrace_monitoring/bovitrace_monitoring.dart';
import 'package:bovitrace_settings/bovitrace_settings.dart';
import 'package:bovitrace_telemetry/bovitrace_telemetry.dart';
import 'package:bovitrace_ui/bovitrace_ui.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

import 'account_section.dart';
import 'dependencies.dart';
import 'widgets/alert_banner.dart';
import 'widgets/map_markers.dart';

/// Tela principal: compõe os microfrontends e liga os eventos entre eles.
///
/// * telemetria → monitoramento: cada nova posição e cada mudança de conexão;
/// * monitoramento → alertas: os [TrackerEvent] gerados (banner + WhatsApp);
/// * configurações → monitoramento/telemetria: raio e parâmetros do broker.
class HomePage extends StatefulWidget {
  const HomePage({super.key});

  @override
  State<HomePage> createState() => _HomePageState();
}

class _HomePageState extends State<HomePage> {
  static const double _sheetMin = 0.24;
  static const double _sheetInitial = 0.36;

  StreamSubscription<TrackerEvent>? _trackerEvents;
  final ValueNotifier<double> _sheetExtent = ValueNotifier(_sheetInitial);
  TrackerEvent? _banner;
  int _bannerId = 0;
  int _recenter = 0;

  AppDependencies get _deps => context.read<AppDependencies>();

  @override
  void initState() {
    super.initState();
    _trackerEvents = context.read<MonitoringBloc>().trackerEvents.listen(_onTrackerEvent);
  }

  @override
  void dispose() {
    _trackerEvents?.cancel();
    _sheetExtent.dispose();
    super.dispose();
  }

  Future<void> _onTrackerEvent(TrackerEvent event) async {
    setState(() {
      _banner = event;
      _bannerId++;
    });
    final phone = context.read<SettingsCubit>().state.settings.alertPhone;
    final result = await _deps.sendTrackerAlert(event, recipient: phone);
    if (result case Failure(:final message)) _notify(message);
  }

  void _notify(String? message) {
    if (message == null || !mounted) return;
    ScaffoldMessenger.of(context).showSnackBar(SnackBar(content: Text(message)));
  }

  static BrokerLinkState _linkState(ConnectionStatus s) => switch (s) {
        ConnectionStatus.connected => BrokerLinkState.online,
        ConnectionStatus.connecting => BrokerLinkState.connecting,
        ConnectionStatus.disconnected => BrokerLinkState.offline,
      };

  void _openSettings() {
    final telemetry = context.read<TelemetryBloc>();
    final monitoring = context.read<MonitoringBloc>();
    Navigator.of(context).push(BoviRoutes.sharedAxisVertical<void>(
      BlocProvider.value(
        value: context.read<SettingsCubit>(),
        child: SettingsPage(
          connection: telemetry.stream.map((s) => _linkState(s.status)).distinct(),
          initialConnection: _linkState(telemetry.state.status),
          mapOptions: [
            for (final p in _deps.mapRegistry.providers)
              MapProviderOption(
                id: p.id,
                label: p.displayName,
                description: p.requiresMissingKey ? 'Requer chave de acesso' : 'Disponível',
                enabled: !p.requiresMissingKey,
              ),
          ],
          onConnect: (s) => telemetry.add(TelemetryConnectRequested(BrokerConfig(
            host: s.brokerHost,
            username: s.username,
            password: s.password,
            topic: s.topic,
          ))),
          onDisconnect: () => telemetry.add(const TelemetryDisconnectRequested()),
          onUseCurrentPositionAsCenter: () => monitoring.add(const MonitoringRecenterRequested()),
          accountSection: const AccountSection(),
        ),
      ),
    ));
  }

  @override
  Widget build(BuildContext context) {
    return MultiBlocListener(
      listeners: [
        BlocListener<TelemetryBloc, TelemetryState>(
          listenWhen: (a, b) => b.lastPosition != null && a.lastPositionAt != b.lastPositionAt,
          listener: (context, s) => context.read<MonitoringBloc>().add(
                MonitoringPositionReceived(position: s.lastPosition!, trackerId: s.topic, at: s.lastPositionAt!),
              ),
        ),
        BlocListener<TelemetryBloc, TelemetryState>(
          listenWhen: (a, b) => a.status.isConnected != b.status.isConnected,
          listener: (context, s) => context
              .read<MonitoringBloc>()
              .add(MonitoringConnectionChanged(connected: s.status.isConnected, trackerId: s.topic)),
        ),
        BlocListener<TelemetryBloc, TelemetryState>(
          listenWhen: (a, b) => a.noticeId != b.noticeId,
          listener: (_, s) => _notify(s.notice),
        ),
        BlocListener<MonitoringBloc, MonitoringState>(
          listenWhen: (a, b) => a.noticeId != b.noticeId,
          listener: (_, s) => _notify(s.notice),
        ),
        BlocListener<SettingsCubit, SettingsState>(
          listenWhen: (a, b) => a.settings.radiusMeters != b.settings.radiusMeters,
          listener: (context, s) =>
              context.read<MonitoringBloc>().add(MonitoringRadiusChanged(s.settings.radiusMeters)),
        ),
      ],
      child: Scaffold(
        body: LayoutBuilder(
          builder: (context, box) => Stack(
            children: [
              Positioned.fill(child: _MapLayer(recenter: _recenter, height: box.maxHeight)),
              const _TopScrim(),
              SafeArea(
                child: Padding(
                  padding: const EdgeInsets.fromLTRB(BoviSpace.lg, BoviSpace.sm, BoviSpace.lg, 0),
                  child: Column(
                    children: [
                      _TopBar(onSettings: _openSettings),
                      const SizedBox(height: BoviSpace.md),
                      AlertBanner(
                        event: _banner,
                        id: _bannerId,
                        onDismiss: () => setState(() => _banner = null),
                      ),
                    ],
                  ),
                ),
              ),
              ValueListenableBuilder<double>(
                valueListenable: _sheetExtent,
                builder: (context, extent, child) => Positioned(
                  right: BoviSpace.lg,
                  bottom: box.maxHeight * extent + BoviSpace.lg,
                  child: child!,
                ),
                child: _MapActions(
                  onRecenter: () => setState(() => _recenter++),
                  onSetCenter: () => context.read<MonitoringBloc>().add(const MonitoringRecenterRequested()),
                ),
              ),
              NotificationListener<DraggableScrollableNotification>(
                onNotification: (n) {
                  _sheetExtent.value = n.extent;
                  return false;
                },
                child: DraggableScrollableSheet(
                  initialChildSize: _sheetInitial,
                  minChildSize: _sheetMin,
                  maxChildSize: 0.75,
                  snap: true,
                  snapSizes: const [_sheetInitial],
                  builder: (context, scroll) => _DataSheet(scroll: scroll, onConnect: _openSettings),
                ),
              ),
            ],
          ),
        ),
      ),
    );
  }
}

/// Mapa em tela cheia (serviço escolhido nas configurações).
class _MapLayer extends StatelessWidget {
  const _MapLayer({required this.recenter, required this.height});

  final int recenter;
  final double height;

  @override
  Widget build(BuildContext context) {
    final registry = context.read<AppDependencies>().mapRegistry;
    final providerId = context.select((SettingsCubit c) => c.state.settings.mapProviderId);
    final position = context.select((TelemetryBloc b) => b.state.lastPosition);
    final online = context.select((TelemetryBloc b) => b.state.status.isConnected);
    final monitoring = context.watch<MonitoringBloc>().state;
    final provider = registry.resolve(providerId);
    final fence = monitoring.geofence;
    final breached = monitoring.lastCheck != null && !monitoring.lastCheck!.inside;

    final scene = MapScene(
      trackerPosition: position,
      geofence: fence == null
          ? null
          : MapGeofence(center: fence.center, radiusMeters: fence.radiusMeters, breached: breached),
      recenterRequest: recenter,
      overlayPadding: EdgeInsets.only(bottom: height * 0.24 + BoviSpace.sm),
      trackerMarker: (_) => TrackerMarker(alert: breached, online: online),
      centerMarker: (_) => const FenceCenterMarker(),
    );

    return KeyedSubtree(key: ValueKey(provider.id), child: provider.buildMap(context, scene));
  }
}

/// Degradê no topo para a barra de status ficar legível sobre o mapa.
class _TopScrim extends StatelessWidget {
  const _TopScrim();

  @override
  Widget build(BuildContext context) => IgnorePointer(
        child: Container(
          height: 150,
          decoration: BoxDecoration(
            gradient: LinearGradient(
              begin: Alignment.topCenter,
              end: Alignment.bottomCenter,
              colors: [BoviColors.background.withValues(alpha: 0.85), BoviColors.background.withValues(alpha: 0)],
            ),
          ),
        ),
      );
}

/// Barra superior: avatar, saudação, estado da conexão e configurações.
class _TopBar extends StatelessWidget {
  const _TopBar({required this.onSettings});

  final VoidCallback onSettings;

  @override
  Widget build(BuildContext context) {
    final user = context.select((AuthCubit c) => c.state.user);
    return GlassCard(
      padding: const EdgeInsets.symmetric(horizontal: BoviSpace.md, vertical: BoviSpace.sm + 2),
      radius: BoviRadius.lg,
      child: Row(
        children: [
          Container(
            width: 42,
            height: 42,
            alignment: Alignment.center,
            decoration: const BoxDecoration(shape: BoxShape.circle, gradient: BoviColors.brandGradient),
            child: Text(user?.initials ?? '?',
                style: const TextStyle(color: BoviColors.background, fontWeight: FontWeight.w900)),
          ),
          const SizedBox(width: BoviSpace.md),
          Expanded(
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text('Olá, ${user?.firstName ?? 'produtor'}',
                    maxLines: 1,
                    overflow: TextOverflow.ellipsis,
                    style: const TextStyle(fontWeight: FontWeight.w800, fontSize: 16)),
                const Text('Monitoramento',
                    maxLines: 1,
                    overflow: TextOverflow.ellipsis,
                    style: TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
              ],
            ),
          ),
          const TelemetryStatusPill(),
          const SizedBox(width: BoviSpace.sm),
          Pressable(
            onTap: onSettings,
            child: Container(
              padding: const EdgeInsets.all(10),
              decoration: BoxDecoration(color: BoviColors.surfaceHigh, borderRadius: BorderRadius.circular(14)),
              child: const Icon(Icons.tune_rounded, color: BoviColors.textPrimary, size: 22),
            ),
          ),
        ],
      ),
    ).animate().fadeIn(duration: BoviMotion.slow).slideY(begin: -0.4, curve: BoviMotion.emphasized);
  }
}

/// Botões flutuantes do mapa.
class _MapActions extends StatelessWidget {
  const _MapActions({required this.onRecenter, required this.onSetCenter});

  final VoidCallback onRecenter;
  final VoidCallback onSetCenter;

  @override
  Widget build(BuildContext context) {
    Widget fab(IconData icon, String tip, VoidCallback onTap) => Tooltip(
          message: tip,
          child: Pressable(
            onTap: onTap,
            child: GlassCard(
              padding: const EdgeInsets.all(14),
              radius: 18,
              child: Icon(icon, color: BoviColors.mint),
            ),
          ),
        );

    return Column(
      children: [
        fab(Icons.flag_rounded, 'Usar posição atual como centro da cerca', onSetCenter),
        const SizedBox(height: BoviSpace.md),
        fab(Icons.my_location_rounded, 'Centralizar no rastreador', onRecenter),
      ],
    ).animate().fadeIn(delay: 400.ms).scaleXY(begin: 0.6, curve: Curves.easeOutBack);
  }
}

/// Painel deslizante com os dados do rastreador.
class _DataSheet extends StatelessWidget {
  const _DataSheet({required this.scroll, required this.onConnect});

  final ScrollController scroll;
  final VoidCallback onConnect;

  @override
  Widget build(BuildContext context) {
    final connected = context.select((TelemetryBloc b) => b.state.status.isConnected);
    final topic = context.select((SettingsCubit c) => c.state.settings.topic);
    final text = Theme.of(context).textTheme;

    return GlassCard(
      radius: BoviRadius.xl,
      blur: 30,
      padding: EdgeInsets.zero,
      tint: BoviColors.surface.withValues(alpha: 0.82),
      child: ListView(
        controller: scroll,
        padding: const EdgeInsets.fromLTRB(BoviSpace.xl, BoviSpace.md, BoviSpace.xl, BoviSpace.xxl),
        children: [
          Center(
            child: Container(
              width: 44,
              height: 5,
              decoration: BoxDecoration(color: BoviColors.glassBorder, borderRadius: BorderRadius.circular(8)),
            ),
          ),
          const SizedBox(height: BoviSpace.lg),
          Row(
            children: [
              Expanded(
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Text('Rastreador', style: text.titleLarge),
                    const SizedBox(height: 2),
                    const LastUpdateLabel(),
                  ],
                ),
              ),
              Container(
                padding: const EdgeInsets.symmetric(horizontal: 10, vertical: 6),
                decoration: BoxDecoration(
                  color: BoviColors.violet.withValues(alpha: 0.15),
                  borderRadius: BorderRadius.circular(100),
                ),
                child: Row(
                  mainAxisSize: MainAxisSize.min,
                  children: [
                    const Icon(Icons.tag_rounded, size: 14, color: BoviColors.violet),
                    const SizedBox(width: 4),
                    Text(topic, style: const TextStyle(color: BoviColors.violet, fontWeight: FontWeight.w700)),
                  ],
                ),
              ),
            ],
          ),
          const SizedBox(height: BoviSpace.lg),
          AnimatedSwitcher(
            duration: BoviMotion.slow,
            switchInCurve: BoviMotion.emphasized,
            transitionBuilder: (child, a) => FadeTransition(
              opacity: a,
              child: SizeTransition(sizeFactor: a, alignment: Alignment.topCenter, child: child),
            ),
            child: connected
                ? const SizedBox.shrink(key: ValueKey('on'))
                : Padding(
                    key: const ValueKey('off'),
                    padding: const EdgeInsets.only(bottom: BoviSpace.lg),
                    child: _ConnectCta(onConnect: onConnect),
                  ),
          ),
          const PositionTiles(),
          const SizedBox(height: BoviSpace.md),
          const GeofenceCard(),
          const SizedBox(height: BoviSpace.md),
          const RawMessageLine(),
        ],
      ),
    );
  }
}

/// Convite para conectar, com o radar animado.
class _ConnectCta extends StatelessWidget {
  const _ConnectCta({required this.onConnect});

  final VoidCallback onConnect;

  @override
  Widget build(BuildContext context) {
    return Container(
      padding: const EdgeInsets.all(BoviSpace.lg),
      decoration: BoxDecoration(
        borderRadius: BorderRadius.circular(BoviRadius.md),
        gradient: LinearGradient(colors: [
          BoviColors.mint.withValues(alpha: 0.14),
          BoviColors.violet.withValues(alpha: 0.14),
        ]),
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
                  child: BlocSelector<TelemetryBloc, TelemetryState, bool>(
                    selector: (s) => s.status == ConnectionStatus.connecting,
                    builder: (_, connecting) => BoviButton(
                      label: 'Conectar',
                      icon: Icons.power_rounded,
                      height: 40,
                      loading: connecting,
                      onPressed: onConnect,
                    ),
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
