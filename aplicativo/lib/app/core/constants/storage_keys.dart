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
  static const role = '${_prefix}role';
  static const teamId = '${_prefix}team_id';
  static const dataSource = '${_prefix}data_source';
  static const cloudUrl = '${_prefix}cloud_url';
  static const cloudToken = '${_prefix}cloud_token';
  static const cloudProvider = '${_prefix}cloud_provider';
  static const brokerPort = '${_prefix}broker_port';
  static const brokerTls = '${_prefix}broker_tls';
  static const brokerCa = '${_prefix}broker_ca';
  static const brokerPreset = '${_prefix}broker_preset';

  // Encrypted storage (Android Keystore).
  static const secretBrokerPassword = '${_prefix}secret.broker_password';
  static const secretCloudToken = '${_prefix}secret.cloud_token';
}
