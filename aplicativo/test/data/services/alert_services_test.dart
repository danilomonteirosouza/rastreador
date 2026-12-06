import 'dart:convert';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/utils/phone_number.dart';
import 'package:app/app/data/datasources/device/sms_gateway.dart';
import 'package:app/app/data/services/alerts/callmebot_alert_service.dart';
import 'package:app/app/data/services/alerts/sms_alert_service.dart';
import 'package:app/app/data/services/alerts/telegram_alert_service.dart';
import 'package:app/app/data/services/alerts/whatsapp_cloud_alert_service.dart';
import 'package:app/app/data/services/alerts/whatsapp_link_alert_service.dart';
import 'package:app/app/domain/entities/alert_recipient.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:http/http.dart' as http;
import 'package:http/testing.dart';

class FakeSmsGateway implements SmsGateway {
  FakeSmsGateway(this.status);

  final SmsSendStatus status;
  final sent = <(String, String)>[];

  @override
  Future<SmsSendStatus> send({required String phone, required String message}) async {
    sent.add((phone, message));
    return status;
  }
}

void main() {
  const recipient = AlertRecipient(phone: '+55 (81) 99999-0000', apiKey: 'k123', chatId: '777');

  test('phone helpers', () {
    expect(PhoneNumber.digits('+55 (81) 99999-0000'), '5581999990000');
    expect(PhoneNumber.international('55 81 99999-0000'), '+5581999990000');
    expect(PhoneNumber.international('abc'), '');
  });

  group('WhatsApp (open chat)', () {
    test('link keeps digits only and encodes the text', () {
      expect(WhatsAppLinkAlertService.buildUri('+55 (81) 99999-0000', 'olá mundo').toString(),
          'https://wa.me/5581999990000?text=ol%C3%A1%20mundo');
    });

    test('opens WhatsApp', () async {
      Uri? opened;
      final service = WhatsAppLinkAlertService(opener: (u) async {
        opened = u;
        return true;
      });
      expect(await service.send(recipient: recipient, message: 'x'), isA<Success<void>>());
      expect(opened!.host, 'wa.me');
      expect(service.isAutomatic, isFalse);
    });
  });

  group('CallMeBot', () {
    test('calls the API with phone, text and key', () async {
      late Uri called;
      final service = CallMeBotAlertService(client: MockClient((r) async {
        called = r.url;
        return http.Response('Message queued. You will receive it in a few seconds.', 200);
      }));
      expect(await service.send(recipient: recipient, message: 'olá'), isA<Success<void>>());
      expect(called.host, 'api.callmebot.com');
      expect(called.queryParameters, {'phone': '+5581999990000', 'text': 'olá', 'apikey': 'k123'});
    });

    test('reports an invalid key', () async {
      final service = CallMeBotAlertService(client: MockClient((_) async => http.Response('APIKey is invalid', 203)));
      expect((await service.send(recipient: recipient, message: 'x') as Failure).message, 'Chave do CallMeBot inválida');
    });
  });

  group('Telegram', () {
    test('is unavailable without a bot token', () {
      expect(TelegramAlertService(botToken: '').isAvailable, isFalse);
      expect(TelegramAlertService(botToken: 'abc').isAvailable, isTrue);
    });

    test('sends to the chat id', () async {
      late http.Request request;
      final service = TelegramAlertService(
        botToken: 'TOKEN',
        client: MockClient((r) async {
          request = r;
          return http.Response('{"ok":true,"result":{}}', 200);
        }),
      );
      expect(await service.send(recipient: recipient, message: 'oi'), isA<Success<void>>());
      expect(request.url.path, '/botTOKEN/sendMessage');
      expect(jsonDecode(request.body), {'chat_id': '777', 'text': 'oi'});
    });

    test('reports the API error', () async {
      final service = TelegramAlertService(
          botToken: 'T',
          client: MockClient((_) async => http.Response('{"ok":false,"description":"chat not found"}', 400)));
      expect((await service.send(recipient: recipient, message: 'x') as Failure).message, contains('chat not found'));
    });

    test('discovers the chat of the latest message', () async {
      final service = TelegramAlertService(
        botToken: 'T',
        client: MockClient((_) async => http.Response(
            '{"ok":true,"result":[{"message":{"chat":{"id":1}}},{"message":{"chat":{"id":12345}}}]}', 200)),
      );
      expect((await service.discoverChatId() as Success<String>).value, '12345');
      final empty = TelegramAlertService(
          botToken: 'T', client: MockClient((_) async => http.Response('{"ok":true,"result":[]}', 200)));
      expect(await empty.discoverChatId(), isA<Failure<String>>());
    });
  });

  group('WhatsApp Cloud API', () {
    const config = WhatsAppCloudConfig(accessToken: 'tok', phoneNumberId: '999', templateName: 'alerta_bovitrace');

    test('is unavailable without credentials', () {
      expect(WhatsAppCloudAlertService(config: const WhatsAppCloudConfig(accessToken: '', phoneNumberId: '', templateName: ''))
          .isAvailable, isFalse);
      expect(WhatsAppCloudAlertService(config: config).isAvailable, isTrue);
    });

    test('sends the template with the flattened text', () async {
      late http.Request request;
      final service = WhatsAppCloudAlertService(
        config: config,
        client: MockClient((r) async {
          request = r;
          return http.Response('{"messages":[{"id":"wamid"}]}', 200);
        }),
      );
      expect(await service.send(recipient: recipient, message: 'linha 1\nlinha 2'), isA<Success<void>>());
      expect(request.url.toString(), 'https://graph.facebook.com/v23.0/999/messages');
      expect(request.headers['Authorization'], 'Bearer tok');
      final body = jsonDecode(request.body) as Map<String, dynamic>;
      expect(body['to'], '5581999990000');
      expect(body['template']['name'], 'alerta_bovitrace');
      expect(body['template']['components'][0]['parameters'][0]['text'], 'linha 1 · linha 2');
    });

    test('reports the API error', () async {
      final service = WhatsAppCloudAlertService(
          config: config,
          client: MockClient((_) async => http.Response('{"error":{"message":"Invalid OAuth access token"}}', 401)));
      expect((await service.send(recipient: recipient, message: 'x') as Failure).message, contains('Invalid OAuth'));
    });
  });

  group('SMS', () {
    test('sends through the SIM in international format', () async {
      final gateway = FakeSmsGateway(SmsSendStatus.sent);
      final service = SmsAlertService(gateway: gateway, opener: (_) async => fail('must not open the SMS app'));
      expect(await service.send(recipient: recipient, message: 'alerta'), isA<Success<void>>());
      expect(gateway.sent.single, ('+5581999990000', 'alerta'));
    });

    test('opens the SMS app without permission and tells the user', () async {
      Uri? opened;
      final service = SmsAlertService(
        gateway: FakeSmsGateway(SmsSendStatus.permissionDenied),
        opener: (u) async {
          opened = u;
          return true;
        },
      );
      expect((await service.send(recipient: recipient, message: 'a b') as Failure).message, contains('Sem permissão'));
      expect(opened!.scheme, 'sms');
      expect(opened!.path, '+5581999990000');
    });

    test('opens the SMS app where automatic sending is unavailable', () async {
      final service = SmsAlertService(gateway: FakeSmsGateway(SmsSendStatus.unavailable), opener: (_) async => true);
      expect(await service.send(recipient: recipient, message: 'x'), isA<Success<void>>());
    });

    test('reports a failed send', () async {
      final service = SmsAlertService(gateway: FakeSmsGateway(SmsSendStatus.failed), opener: (_) async => true);
      expect(await service.send(recipient: recipient, message: 'x'), isA<Failure<void>>());
    });
  });
}
