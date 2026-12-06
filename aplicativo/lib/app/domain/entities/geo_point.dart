import 'package:equatable/equatable.dart';

/// Geographic coordinate (decimal degrees, WGS-84), independent of any map library.
class GeoPoint extends Equatable {
  const GeoPoint(this.latitude, this.longitude)
      : assert(latitude >= -90 && latitude <= 90, 'latitude out of [-90, 90]'),
        assert(longitude >= -180 && longitude <= 180, 'longitude out of [-180, 180]');

  /// Validates the bounds; returns `null` when invalid.
  static GeoPoint? tryCreate(double latitude, double longitude) {
    if (latitude.isNaN || longitude.isNaN) return null;
    if (latitude < -90 || latitude > 90) return null;
    if (longitude < -180 || longitude > 180) return null;
    return GeoPoint(latitude, longitude);
  }

  final double latitude;
  final double longitude;

  /// `latitude: -7.5609000, longitude: -35.0020000` (the format published by the firmware).
  String format({int decimals = 7}) =>
      'latitude: ${latitude.toStringAsFixed(decimals)}, longitude: ${longitude.toStringAsFixed(decimals)}';

  @override
  List<Object?> get props => [latitude, longitude];

  @override
  String toString() => 'GeoPoint($latitude, $longitude)';
}
