/// System defaults.
abstract final class AppConstants {
  /// MQTT topic where the firmware publishes positions (protocol value, kept in Portuguese).
  static const defaultTopic = 'rastreador';

  /// Default geofence radius.
  static const defaultRadiusMeters = 500.0;

  /// Silence that marks the tracker as offline.
  static const offlineThreshold = Duration(seconds: 60);

  /// Period of the offline check.
  static const monitorTick = Duration(seconds: 5);

  /// Minimum duration of the animated splash.
  static const splashMinimum = Duration(milliseconds: 2600);
}
