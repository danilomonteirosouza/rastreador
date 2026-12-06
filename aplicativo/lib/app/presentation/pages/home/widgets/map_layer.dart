import 'package:app/app/presentation/pages/home/home_controller.dart';
import 'package:app/app/presentation/pages/home/widgets/map_markers.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:app/app/presentation/services/tracker_monitor.dart';
import 'package:app/app/presentation/shared/map/map_provider_registry.dart';
import 'package:app/app/presentation/shared/map/map_scene.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';
import 'package:get_it/get_it.dart';

/// Full-screen map using the service chosen in the settings.
class MapLayer extends StatelessWidget {
  const MapLayer({super.key, required this.height, required this.sheetMin});

  final double height;
  final double sheetMin;

  @override
  Widget build(BuildContext context) {
    final registry = GetIt.instance<MapProviderRegistry>();
    final providerId = context.select((SettingsStore s) => s.state.mapProviderId);
    final position = context.select((TelemetrySession t) => t.state.lastPosition);
    final online = context.select((TelemetrySession t) => t.state.status.isConnected);
    final recenter = context.select((HomeController c) => c.state.recenterRequest);
    final monitoring = context.watch<TrackerMonitor>().state;
    final provider = registry.resolve(providerId);
    final fence = monitoring.geofence;

    final scene = MapScene(
      trackerPosition: position,
      geofence: fence == null
          ? null
          : MapGeofence(center: fence.center, radiusMeters: fence.radiusMeters, breached: monitoring.breached),
      recenterRequest: recenter,
      overlayPadding: EdgeInsets.only(bottom: height * sheetMin + BoviSpace.sm),
      trackerMarker: (_) => TrackerMarker(alert: monitoring.breached, online: online),
      centerMarker: (_) => const FenceCenterMarker(),
    );

    // The key rebuilds the map when the service changes.
    return KeyedSubtree(key: ValueKey(provider.id), child: provider.buildMap(context, scene));
  }
}
