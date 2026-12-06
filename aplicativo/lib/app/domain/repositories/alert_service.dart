import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/alert_recipient.dart';

/// Contract of an alert delivery service (WhatsApp, SMS, Telegram…).
///
/// To add a service, implement this contract in `data/services/alerts/` and
/// list it in the registry of the global injection. Display texts are
/// user-facing (Portuguese).
abstract interface class AlertService {
  /// Stable id, saved in the settings.
  String get id;

  /// Name shown in the settings.
  String get displayName;

  /// One-line description shown in the settings.
  String get description;

  /// Short setup instructions shown under the fields.
  String get setupHint;

  /// Recipient fields the user must fill in.
  Set<AlertField> get requiredFields;

  /// `true` when the message leaves without any user action.
  bool get isAutomatic;

  /// `false` when app-level credentials (in `secrets.dart`) are missing.
  bool get isAvailable;

  /// Sends [message] to [recipient].
  Future<Result<void>> send({required AlertRecipient recipient, required String message});
}

/// Marker: the device itself sends the alerts (it checks the geofence with
/// its own GPS), so the app does not send them; `send` is only used for tests.
abstract interface class AlertsSentByDevice {}

/// Optional capability: finds the recipient id by itself (e.g. the Telegram
/// chat that last wrote to the bot).
abstract interface class AlertRecipientDiscovery {
  Future<Result<String>> discoverChatId();
}
