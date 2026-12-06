import 'dart:async';
import 'dart:convert';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/alert_recipient.dart';
import 'package:app/app/domain/repositories/alert_service.dart';
import 'package:http/http.dart' as http;

/// Telegram bot (official and free). The bot token comes from `secrets.dart`;
/// the recipient is the chat id of whoever sent /start to the bot.
class TelegramAlertService implements AlertService, AlertRecipientDiscovery {
  TelegramAlertService({required String botToken, http.Client? client})
      : _token = botToken.trim(),
        _client = client ?? http.Client();

  static const serviceId = 'telegram';

  final String _token;
  final http.Client _client;

  @override
  String get id => serviceId;
  @override
  String get displayName => 'Telegram (bot)';
  @override
  String get description => 'Envia sozinho pelo Telegram, grátis e oficial';
  @override
  String get setupHint => 'Abra o seu bot no Telegram, envie /start e toque em "Detectar".';
  @override
  Set<AlertField> get requiredFields => const {AlertField.chatId};
  @override
  bool get isAutomatic => true;
  @override
  bool get isAvailable => _token.isNotEmpty;

  Uri _method(String name) => Uri.parse('https://api.telegram.org/bot$_token/$name');

  @override
  Future<Result<void>> send({required AlertRecipient recipient, required String message}) async {
    try {
      final response = await _client
          .post(_method('sendMessage'),
              headers: {'Content-Type': 'application/json'},
              body: jsonEncode({'chat_id': recipient.chatId.trim(), 'text': message}))
          .timeout(const Duration(seconds: 20));
      final json = jsonDecode(response.body) as Map<String, dynamic>;
      if (json['ok'] == true) return const Success(null);
      return Failure('Telegram recusou o envio: ${json['description'] ?? response.statusCode}');
    } on TimeoutException {
      return const Failure('Telegram não respondeu a tempo');
    } catch (e) {
      return Failure('Falha ao enviar pelo Telegram: $e', e);
    }
  }

  /// Chat id of the latest message received by the bot.
  @override
  Future<Result<String>> discoverChatId() async {
    try {
      final response = await _client.get(_method('getUpdates')).timeout(const Duration(seconds: 20));
      final json = jsonDecode(response.body) as Map<String, dynamic>;
      if (json['ok'] != true) return Failure('Telegram recusou a consulta: ${json['description']}');
      final updates = (json['result'] as List).cast<Map<String, dynamic>>();
      for (final update in updates.reversed) {
        final message = (update['message'] ?? update['my_chat_member']) as Map<String, dynamic>?;
        final chat = message?['chat'] as Map<String, dynamic>?;
        if (chat?['id'] != null) return Success('${chat!['id']}');
      }
      return const Failure('Nenhuma mensagem encontrada: envie /start ao seu bot e tente de novo');
    } on TimeoutException {
      return const Failure('Telegram não respondeu a tempo');
    } catch (e) {
      return Failure('Falha ao consultar o Telegram: $e', e);
    }
  }
}
