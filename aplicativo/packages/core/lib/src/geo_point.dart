import 'package:equatable/equatable.dart';

/// Coordenada geográfica (graus decimais, WGS-84).
///
/// Entidade de domínio independente de qualquer biblioteca de mapa: cada
/// adaptador de mapa converte para o seu próprio tipo.
class GeoPoint extends Equatable {
  const GeoPoint(this.latitude, this.longitude)
      : assert(latitude >= -90 && latitude <= 90, 'latitude fora de [-90, 90]'),
        assert(
          longitude >= -180 && longitude <= 180,
          'longitude fora de [-180, 180]',
        );

  /// Cria a coordenada validando os limites; devolve `null` se inválida.
  static GeoPoint? tryCreate(double latitude, double longitude) {
    if (latitude.isNaN || longitude.isNaN) return null;
    if (latitude < -90 || latitude > 90) return null;
    if (longitude < -180 || longitude > 180) return null;
    return GeoPoint(latitude, longitude);
  }

  final double latitude;
  final double longitude;

  /// `latitude: -7.5609000, longitude: -35.0020000`
  String format({int decimals = 7}) =>
      'latitude: ${latitude.toStringAsFixed(decimals)}, '
      'longitude: ${longitude.toStringAsFixed(decimals)}';

  @override
  List<Object?> get props => [latitude, longitude];

  @override
  String toString() => 'GeoPoint($latitude, $longitude)';
}
