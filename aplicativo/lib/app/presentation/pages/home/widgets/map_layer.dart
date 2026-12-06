import 'package:app/app/presentation/pages/home/home_controller.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/herd/animal_marker.dart';
import 'package:app/app/presentation/shared/herd/tracker_sheet.dart';
import 'package:app/app/presentation/shared/map/map_provider_registry.dart';
import 'package:app/app/presentation/shared/map/map_scene.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';
import 'package:get_it/get_it.dart';

/// Full-screen map with every animal and area, using the chosen map service.
class MapLayer extends StatelessWidget {
  const MapLayer({super.key, required this.bottomPadding});

  final double bottomPadding;

  @override
  Widget build(BuildContext context) {
    final registry = GetIt.instance<MapProviderRegistry>();
    final providerId = context.select((SettingsStore s) => s.state.mapProviderId);
    final herd = context.watch<HerdSession>().state;
    final home = context.watch<HomeController>().state;
    final provider = registry.resolve(providerId);

    final outsideAreas = {for (final t in herd.trackers) if (t.health == TrackerHealth.outside && t.area != null) t.area!.id};
    final scene = MapScene(
      animals: [
        for (final t in herd.trackers)
          if (t.live.position != null)
            MapAnimal(
              id: t.id,
              position: t.live.position!,
              label: t.tracker.name,
              colorValue: BoviColors.herdColor(t.tracker.colorIndex).toARGB32(),
              alert: t.health == TrackerHealth.outside,
              silent: t.health == TrackerHealth.silent,
              selected: t.id == home.selectedId,
            ),
      ],
      areas: [
        for (final a in herd.areas)
          MapArea(id: a.id, center: a.center, radiusMeters: a.radiusMeters, label: a.name, breached: outsideAreas.contains(a.id)),
      ],
      focus: home.focus,
      focusRequest: home.focusRequest,
      fitRequest: home.fitRequest,
      overlayPadding: EdgeInsets.only(bottom: bottomPadding),
      animalMarker: (_, a) => AnimalMarker(animal: a),
      onAnimalTap: (id) {
        final controller = context.read<HomeController>();
        controller.focusOn(id);
        showTrackerSheet(context, id, onFocus: () => controller.focusOn(id));
      },
    );

    // The key rebuilds the map when the service changes.
    return KeyedSubtree(key: ValueKey(provider.id), child: provider.buildMap(context, scene));
  }
}
