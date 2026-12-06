/// System defaults.
abstract final class AppConstants {
  /// Root of the device topics: rastreador/<device id>/... (protocol value, kept in Portuguese).
  static const defaultTopic = 'rastreador';

  /// Default geofence radius.
  static const defaultRadiusMeters = 500.0;

  /// Silence that marks a tracker as offline (positions every ~60 s plus the GPS time).
  static const offlineThreshold = Duration(minutes: 3);

  /// Period of the offline check.
  static const monitorTick = Duration(seconds: 15);

  /// Herd database (animals and areas), separate from the accounts database.
  static const herdDatabaseFile = 'bovitrace_herd.db';

  /// Minimum duration of the animated splash.
  static const splashMinimum = Duration(milliseconds: 2600);
}
