import 'package:flutter/widgets.dart';

import 'map_scene.dart';

/// Contrato de todo serviço de mapa (Open/Closed: novos serviços estendem esta
/// classe; o restante do aplicativo não muda).
abstract class MapProvider {
  const MapProvider();

  /// Identificador estável, salvo nas configurações (ex.: `osm`).
  String get id;

  /// Nome exibido na tela de configurações.
  String get displayName;

  /// `true` se o serviço exige chave/token e ela não foi informada.
  bool get requiresMissingKey => false;

  /// Constrói o widget que desenha a [scene].
  Widget buildMap(BuildContext context, MapScene scene);
}
