import 'package:flutter/services.dart';

/// Outcome of an SMS sent through the phone's own SIM.
enum SmsSendStatus { sent, permissionDenied, unavailable, failed }

/// Sends SMS through the phone's SIM (Android `SmsManager`, see MainActivity.kt).
abstract interface class SmsGateway {
  Future<SmsSendStatus> send({required String phone, required String message});
}

class PlatformSmsGateway implements SmsGateway {
  const PlatformSmsGateway();

  static const _channel = MethodChannel('bovitrace/sms');

  @override
  Future<SmsSendStatus> send({required String phone, required String message}) async {
    try {
      await _channel.invokeMethod<void>('send', {'phone': phone, 'message': message});
      return SmsSendStatus.sent;
    } on MissingPluginException {
      return SmsSendStatus.unavailable; // iOS / platforms without the native channel
    } on PlatformException catch (e) {
      return switch (e.code) {
        'permission_denied' => SmsSendStatus.permissionDenied,
        'unavailable' => SmsSendStatus.unavailable,
        _ => SmsSendStatus.failed,
      };
    }
  }
}
