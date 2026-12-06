import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/presentation/shared/map/map_provider.dart';
import 'package:app/app/presentation/shared/map/map_scene.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:flutter/material.dart';
import 'package:flutter_map/flutter_map.dart';
import 'package:latlong2/latlong.dart';

/// Base class for raster tile services (XYZ).
///
/// A new service only provides the URL, attribution and, if needed, the key.
/// Example (MapTiler, paid):
///
/// ```dart
/// class MapTilerProvider extends TileMapProvider {
///   const MapTilerProvider({required this.apiKey});
///   final String apiKey;
///   @override String get id => 'maptiler';
///   @override String get displayName => 'MapTiler Streets';
///   @override String get urlTemplate =>
///       'https://api.maptiler.com/maps/streets-v2/{z}/{x}/{y}.png?key={key}';
///   @override Map<String, String> get urlParameters => {'key': apiKey};
///   @override List<String> get attributions => ['© MapTiler', '© OpenStreetMap contributors'];
///   @override bool get requiresMissingKey => apiKey.isEmpty;
/// }
/// ```
abstract class TileMapProvider extends MapProvider {
  const TileMapProvider();

  /// XYZ URL with `{z}`, `{x}`, `{y}` and extra placeholders in braces.
  String get urlTemplate;

  /// Values for the extra URL placeholders (e.g. `{'key': '...'}`).
  Map<String, String> get urlParameters => const {};

  /// Subdomains for `{s}`, when used.
  List<String> get subdomains => const [];

  /// Attribution texts required by the service.
  List<String> get attributions;

  double get maxZoom => 19;

  /// App identification sent to the tile server.
  String get userAgentPackageName => 'br.edu.ete.bovitrace';

  @override
  Widget buildMap(BuildContext context, MapScene scene) => _TileMapView(provider: this, scene: scene);
}

/// Draws the scene with `flutter_map`: every area and animal; fits the herd
/// on the first data and on request, and flies to the focused animal.
class _TileMapView extends StatefulWidget {
  const _TileMapView({required this.provider, required this.scene});

  final TileMapProvider provider;
  final MapScene scene;

  @override
  State<_TileMapView> createState() => _TileMapViewState();
}

class _TileMapViewState extends State<_TileMapView> with SingleTickerProviderStateMixin {
  final MapController _controller = MapController();
  AnimationController? _anim;
  bool _ready = false;
  bool _fittedOnce = false;

  static LatLng _ll(GeoPoint p) => LatLng(p.latitude, p.longitude);

  @override
  void dispose() {
    _anim?.dispose();
    super.dispose();
  }

  @override
  void didUpdateWidget(covariant _TileMapView oldWidget) {
    super.didUpdateWidget(oldWidget);
    final scene = widget.scene;
    if (scene.fitRequest != oldWidget.scene.fitRequest) {
      _fit(animate: true);
    } else if (!_fittedOnce && scene.animals.isNotEmpty) {
      _fit(animate: true);
    }
    if (scene.focusRequest != oldWidget.scene.focusRequest && scene.focus != null) _flyTo(scene.focus!);
  }

  List<LatLng> _points() => [
        for (final a in widget.scene.animals) _ll(a.position),
        for (final area in widget.scene.areas) _ll(area.center),
      ];

  void _fit({required bool animate}) {
    if (!_ready) return;
    final points = _points();
    if (points.isEmpty) return;
    _fittedOnce = widget.scene.animals.isNotEmpty;
    WidgetsBinding.instance.addPostFrameCallback((_) {
      if (!mounted) return;
      if (points.length == 1) {
        _animateTo(points.first, widget.scene.followZoom);
        return;
      }
      final camera = CameraFit.coordinates(
        coordinates: points,
        padding: widget.scene.overlayPadding + const EdgeInsets.fromLTRB(48, 140, 72, 48),
        maxZoom: widget.scene.followZoom,
      ).fit(_controller.camera);
      _animateTo(camera.center, camera.zoom);
    });
  }

  void _flyTo(GeoPoint position) {
    if (!_ready) return;
    WidgetsBinding.instance.addPostFrameCallback((_) {
      if (!mounted) return;
      final current = _controller.camera.zoom;
      _animateTo(_ll(position), current < widget.scene.followZoom ? widget.scene.followZoom : current);
    });
  }

  /// Smooth camera move (center and zoom interpolated over ~700 ms).
  void _animateTo(LatLng target, double zoom) {
    final from = _controller.camera.center;
    final fromZoom = _controller.camera.zoom;
    _anim?.dispose();
    final anim = AnimationController(vsync: this, duration: const Duration(milliseconds: 700));
    final curve = CurvedAnimation(parent: anim, curve: Curves.easeInOutCubic);
    anim.addListener(() {
      final t = curve.value;
      _controller.move(
        LatLng(from.latitude + (target.latitude - from.latitude) * t,
            from.longitude + (target.longitude - from.longitude) * t),
        fromZoom + (zoom - fromZoom) * t,
      );
    });
    _anim = anim..forward();
  }

  Widget _defaultMarker(BuildContext context, MapAnimal a) {
    final color = a.alert ? BoviColors.danger : Color(a.colorValue);
    return Icon(Icons.location_pin, size: 44, color: a.silent ? BoviColors.textMuted : color);
  }

  @override
  Widget build(BuildContext context) {
    final scene = widget.scene;
    final provider = widget.provider;
    final builder = scene.animalMarker ?? _defaultMarker;

    return FlutterMap(
      mapController: _controller,
      options: MapOptions(
        initialCenter: _ll(scene.animals.isNotEmpty ? scene.animals.first.position : scene.initialCenter),
        initialZoom: scene.animals.isNotEmpty ? scene.followZoom : scene.initialZoom,
        onMapReady: () {
          _ready = true;
          _fit(animate: false);
        },
      ),
      children: [
        TileLayer(
          urlTemplate: provider.urlTemplate,
          additionalOptions: provider.urlParameters,
          subdomains: provider.subdomains,
          maxZoom: provider.maxZoom,
          userAgentPackageName: provider.userAgentPackageName,
        ),
        CircleLayer(circles: [
          for (final area in scene.areas)
            CircleMarker(
              point: _ll(area.center),
              radius: area.radiusMeters,
              useRadiusInMeter: true,
              color: (area.breached ? BoviColors.danger : BoviColors.violet).withValues(alpha: 0.10),
              borderColor: area.breached ? BoviColors.danger : BoviColors.violet.withValues(alpha: 0.8),
              borderStrokeWidth: 2,
            ),
        ]),
        MarkerLayer(markers: [
          for (final a in scene.animals)
            Marker(
              point: _ll(a.position),
              width: 120,
              height: 86,
              alignment: Alignment.topCenter,
              child: GestureDetector(
                onTap: scene.onAnimalTap == null ? null : () => scene.onAnimalTap!(a.id),
                child: builder(context, a),
              ),
            ),
        ]),
        Padding(
          padding: scene.overlayPadding,
          child: RichAttributionWidget(
            alignment: AttributionAlignment.bottomLeft,
            attributions: [for (final text in provider.attributions) TextSourceAttribution(text)],
          ),
        ),
      ],
    );
  }
}
