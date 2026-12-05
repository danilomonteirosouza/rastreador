import 'dart:async';

import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:bovitrace_map_kit/bovitrace_map_kit.dart';
import 'package:bovitrace_monitoring/bovitrace_monitoring.dart';
import 'package:bovitrace_settings/bovitrace_settings.dart';
import 'package:bovitrace_telemetry/bovitrace_telemetry.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

import 'dependencies.dart';
import 'theme.dart';

/// Tela principal: compõe os microfrontends e liga os eventos entre eles.
///
/// * telemetria → monitoramento: cada nova posição e cada mudança de conexão;
/// * monitoramento → alertas: os [TrackerEvent] gerados;
/// * configurações → monitoramento/telemetria: raio e parâmetros do broker.
class HomePage extends StatefulWidget {
  const HomePage({super.key});

  @override
  State<HomePage> createState() => _HomePageState();
}

class _HomePageState extends State<HomePage> {
  StreamSubscription<TrackerEvent>? _trackerEvents;

  AppDependencies get _deps => context.read<AppDependencies>();

  @override
  void initState() {
    super.initState();
    _trackerEvents = context.read<MonitoringBloc>().trackerEvents.listen(_onTrackerEvent);
  }

  @override
  void dispose() {
    _trackerEvents?.cancel();
    super.dispose();
  }

  Future<void> _onTrackerEvent(TrackerEvent event) async {
    final phone = context.read<SettingsCubit>().state.settings.alertPhone;
    final result = await _deps.sendTrackerAlert(event, recipient: phone);
    if (result case Failure(:final message)) _notify(message);
  }

  void _notify(String? message) {
    if (message == null || !mounted) return;
    ScaffoldMessenger.of(context).showSnackBar(SnackBar(content: Text(message)));
  }

  void _openSettings() {
    final telemetry = context.read<TelemetryBloc>();
    final monitoring = context.read<MonitoringBloc>();
    SettingsSheet.show(
      context,
      isConnected: telemetry.state.status.isConnected,
      mapOptions: [
        for (final p in _deps.mapRegistry.providers)
          MapProviderOption(id: p.id, label: p.requiresMissingKey ? '${p.displayName} (sem chave)' : p.displayName),
      ],
      onConnect: (s) => telemetry.add(TelemetryConnectRequested(BrokerConfig(
        host: s.brokerHost,
        username: s.username,
        password: s.password,
        topic: s.topic,
      ))),
      onDisconnect: () => telemetry.add(const TelemetryDisconnectRequested()),
      onUseCurrentPositionAsCenter: (_) => monitoring.add(const MonitoringRecenterRequested()),
    );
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
        appBar: AppBar(
          title: const Text('CENTRAL DE COMANDO',
              style: TextStyle(letterSpacing: 2, fontWeight: FontWeight.bold, fontSize: 16)),
          centerTitle: true,
          backgroundColor: AppColors.surface,
          actions: [
            BlocSelector<TelemetryBloc, TelemetryState, bool>(
              selector: (s) => s.status.isConnected,
              builder: (_, connected) => IconButton(
                icon: Icon(Icons.settings, color: connected ? Colors.green : Colors.white),
                onPressed: _openSettings,
              ),
            ),
          ],
        ),
        body: const Column(
          children: [
            Expanded(flex: 3, child: _MapPanel()),
            Expanded(flex: 1, child: _DataPanel()),
          ],
        ),
      ),
    );
  }
}

/// Mapa: o serviço vem das configurações; a cena, da telemetria e do monitoramento.
class _MapPanel extends StatelessWidget {
  const _MapPanel();

  @override
  Widget build(BuildContext context) {
    final registry = context.read<AppDependencies>().mapRegistry;
    final providerId = context.select((SettingsCubit c) => c.state.settings.mapProviderId);
    final position = context.select((TelemetryBloc b) => b.state.lastPosition);
    final geofence = context.select((MonitoringBloc b) => b.state.geofence);
    final provider = registry.resolve(providerId);

    final scene = MapScene(
      trackerPosition: position,
      geofence: geofence == null ? null : MapGeofence(center: geofence.center, radiusMeters: geofence.radiusMeters),
    );

    return Container(
      margin: const EdgeInsets.all(15),
      decoration: BoxDecoration(
        border: Border.all(color: AppColors.accent.withValues(alpha: 0.3), width: 2),
        borderRadius: BorderRadius.circular(25),
      ),
      child: ClipRRect(
        borderRadius: BorderRadius.circular(23),
        // A chave força a recriação do mapa ao trocar de serviço.
        child: KeyedSubtree(key: ValueKey(provider.id), child: provider.buildMap(context, scene)),
      ),
    );
  }
}

/// Painel inferior: widgets dos microfrontends de telemetria e monitoramento.
class _DataPanel extends StatelessWidget {
  const _DataPanel();

  @override
  Widget build(BuildContext context) => Container(
        width: double.infinity,
        padding: const EdgeInsets.symmetric(horizontal: 25, vertical: 20),
        decoration: const BoxDecoration(
          color: AppColors.surface,
          borderRadius: BorderRadius.only(topLeft: Radius.circular(40), topRight: Radius.circular(40)),
          boxShadow: [BoxShadow(color: Colors.black54, blurRadius: 10, offset: Offset(0, -5))],
        ),
        child: const Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Row(
              mainAxisAlignment: MainAxisAlignment.spaceBetween,
              children: [
                Text('DADOS DO RASTREADOR',
                    style: TextStyle(
                        color: AppColors.accent, fontSize: 12, fontWeight: FontWeight.bold, letterSpacing: 1.5)),
                TelemetryStatusChip(),
              ],
            ),
            SizedBox(height: 14),
            PositionReadout(),
            SizedBox(height: 10),
            GeofenceSummary(),
            Spacer(),
            RawMessageLine(),
          ],
        ),
      );
}
