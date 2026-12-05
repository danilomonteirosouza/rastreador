import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:flutter/material.dart';
import 'package:flutter_map/flutter_map.dart';
import 'package:latlong2/latlong.dart';

import '../domain/map_provider.dart';
import '../domain/map_scene.dart';

/// Classe-base para serviços de mapa por blocos (raster XYZ).
///
/// Um novo serviço só precisa informar a URL, a atribuição e, se houver, a
/// chave. Exemplo (MapTiler, pago):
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

  /// URL no formato XYZ, com `{z}`, `{x}`, `{y}` e parâmetros entre chaves.
  String get urlTemplate;

  /// Valores dos parâmetros extras da URL (ex.: `{'key': '...'}`).
  Map<String, String> get urlParameters => const {};

  /// Subdomínios para `{s}`, se o serviço usar.
  List<String> get subdomains => const [];

  /// Textos de atribuição exigidos pelo serviço.
  List<String> get attributions;

  double get maxZoom => 19;

  /// Identificação do aplicativo enviada ao servidor de blocos.
  String get userAgentPackageName => 'br.edu.ete.bovitrace';

  @override
  Widget buildMap(BuildContext context, MapScene scene) =>
      _TileMapView(provider: this, scene: scene);
}

/// Desenha a cena com `flutter_map` e centraliza o mapa a cada nova posição.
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

  @override
  void dispose() {
    _anim?.dispose();
    super.dispose();
  }

  static LatLng _ll(GeoPoint p) => LatLng(p.latitude, p.longitude);

  @override
  void didUpdateWidget(covariant _TileMapView oldWidget) {
    super.didUpdateWidget(oldWidget);
    final position = widget.scene.trackerPosition;
    final moved = position != oldWidget.scene.trackerPosition;
    final asked = widget.scene.recenterRequest != oldWidget.scene.recenterRequest;
    if (position != null && (moved || asked)) _follow(position);
  }

  void _follow(GeoPoint position) {
    if (!_ready) return;
    WidgetsBinding.instance.addPostFrameCallback((_) {
      if (!mounted) return;
      final current = _controller.camera.zoom;
      _animateTo(_ll(position), current < widget.scene.followZoom ? widget.scene.followZoom : current);
    });
  }

  /// Movimento suave da câmera (interpolação de centro e zoom em ~700 ms).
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

  @override
  Widget build(BuildContext context) {
    final scene = widget.scene;
    final provider = widget.provider;
    final geofence = scene.geofence;
    final position = scene.trackerPosition;

    return FlutterMap(
      mapController: _controller,
      options: MapOptions(
        initialCenter: _ll(position ?? scene.initialCenter),
        initialZoom: position == null ? scene.initialZoom : scene.followZoom,
        onMapReady: () {
          _ready = true;
          if (position != null) _follow(position);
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
        if (geofence != null)
          CircleLayer(
            circles: [
              CircleMarker(
                point: _ll(geofence.center),
                radius: geofence.radiusMeters,
                useRadiusInMeter: true,
                color: (geofence.breached ? const Color(0xFFFF5C7A) : const Color(0xFF64FFDA)).withValues(alpha: 0.12),
                borderColor: geofence.breached ? const Color(0xFFFF5C7A) : const Color(0xFF64FFDA),
                borderStrokeWidth: 2,
              ),
            ],
          ),
        MarkerLayer(
          markers: [
            if (geofence != null)
              Marker(
                point: _ll(geofence.center),
                width: 60,
                height: 60,
                child: scene.centerMarker?.call(context) ??
                    const Icon(Icons.radio_button_checked, size: 24, color: Colors.yellow),
              ),
            if (position != null)
              Marker(
                point: _ll(position),
                width: 80,
                height: 80,
                child: scene.trackerMarker?.call(context) ??
                    const Icon(Icons.location_pin, size: 50, color: Colors.cyan),
              ),
          ],
        ),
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
