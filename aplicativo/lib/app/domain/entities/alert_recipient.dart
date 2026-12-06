import 'package:equatable/equatable.dart';

/// Recipient data a service may need. Each service uses only the fields it
/// declares in `AlertService.requiredFields`.
enum AlertField { phone, apiKey, chatId }

class AlertRecipient extends Equatable {
  const AlertRecipient({this.phone = '', this.apiKey = '', this.chatId = ''});

  /// Phone with country and area codes (e.g. 5581999999999).
  final String phone;

  /// Personal key of the recipient (e.g. CallMeBot).
  final String apiKey;

  /// Chat id (e.g. Telegram).
  final String chatId;

  String valueOf(AlertField field) => switch (field) {
        AlertField.phone => phone,
        AlertField.apiKey => apiKey,
        AlertField.chatId => chatId,
      };

  @override
  List<Object?> get props => [phone, apiKey, chatId];

  /// Safe for logs (no key).
  @override
  String toString() => 'AlertRecipient(phone: $phone, chatId: $chatId, apiKey: ${apiKey.isEmpty ? '-' : '***'})';
}
