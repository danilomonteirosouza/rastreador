/// Names used in local storage.
abstract final class StorageKeys {
  /// SQLite database holding users and the session.
  static const databaseFile = 'bovitrace.db';

  static const _prefix = 'bovitrace.';
  static const brokerHost = '${_prefix}broker_host';
  static const username = '${_prefix}username';
  static const topic = '${_prefix}topic';
  static const radiusMeters = '${_prefix}radius_m';
  static const alertPhone = '${_prefix}alert_phone';
  static const mapProvider = '${_prefix}map_provider';
  static const alertService = '${_prefix}alert_service';
  static const alertApiKey = '${_prefix}alert_api_key';
  static const alertChatId = '${_prefix}alert_chat_id';
}
