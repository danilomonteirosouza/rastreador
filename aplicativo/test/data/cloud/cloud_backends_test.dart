import 'dart:convert';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/data/repositories/cloud_herd_registry.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/entities/cloud_registry_config.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/domain/entities/server_presets.dart';
import 'package:app/app/domain/repositories/herd_registry.dart';
import 'package:app/app/domain/usecases/telemetry/device_outputs.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:http/http.dart' as http;
import 'package:http/testing.dart';

void main() {
  final requests = <http.Request>[];
  http.Response Function(http.Request) answer = (_) => http.Response('{}', 200);
  final client = MockClient((r) async {
    requests.add(r);
    return answer(r);
  });
  setUp(requests.clear);

  CloudHerdRegistry registry(CloudProvider p, String url, String key) => CloudHerdRegistry(
        config: () => CloudRegistryConfig(baseUrl: url, token: key, provider: p),
        logger: const SilentLogger(),
        client: client,
      );

  test('Firebase: records under /bovitrace/{kind}/{key}.json?auth=, e-mails with "," for "."', () async {
    final r = registry(CloudProvider.firebase, 'https://boi-default-rtdb.firebaseio.com/', 's3cr3t');
    await r.putUser(const UserAccess(email: 'ana.silva@x.com', role: AppRole.manager));
    await r.removeTracker('c82e');
    expect(requests[0].method, 'PUT');
    expect(requests[0].url.toString(), 'https://boi-default-rtdb.firebaseio.com/bovitrace/usuarios/ana,silva@x,com.json?auth=s3cr3t');
    expect(jsonDecode(requests[0].body)['email'], 'ana.silva@x.com');
    expect(requests[1].method, 'DELETE');
    expect(requests[1].url.path, '/bovitrace/animais/c82e.json');
  });

  test('Firebase: the whole tree is read once and becomes changes', () async {
    answer = (_) => http.Response(
        jsonEncode({
          'animais': {'c82e': {'id': 'c82e', 'name': 'Mimosa', 'color': 1, 'created': 0}},
          'ajustes': {'supervisao': {'id': 'supervisao', 'phones': ['5581922222222']}},
        }),
        200);
    final r = registry(CloudProvider.firebase, 'https://boi.firebaseio.com', 'k');
    final changes = <RegistryChange>[];
    final sub = r.changes.listen(changes.add);
    await r.start();
    r.stop();
    await Future<void>.delayed(Duration.zero);
    expect(changes.whereType<TrackerChanged>().single.tracker!.name, 'Mimosa');
    expect(changes.whereType<SupervisionChanged>().single.phones, ['5581922222222']);
    await sub.cancel();
  });

  test('Supabase: upsert into bovitrace_registro with apikey and merge-duplicates', () async {
    answer = (_) => http.Response('', 201);
    final r = registry(CloudProvider.supabase, 'https://abc.supabase.co', 'key1');
    await r.putTeam(const Team(id: 'e1', name: 'Retiro'));
    final q = requests.single;
    expect(q.method, 'POST');
    expect(q.url.toString(), 'https://abc.supabase.co/rest/v1/bovitrace_registro?on_conflict=kind,id');
    expect(q.headers['apikey'], 'key1');
    expect(q.headers['Authorization'], 'Bearer key1');
    expect(q.headers['Prefer'], contains('resolution=merge-duplicates'));
    expect(jsonDecode(q.body), {'kind': 'equipes', 'id': 'e1', 'data': {'id': 'e1', 'name': 'Retiro', 'responsible': '', 'phone': ''}});
  });

  test('own API: Bearer key and the /herd contract', () async {
    answer = (_) => http.Response(jsonEncode({'animais': [], 'areas': [], 'equipes': [{'id': 'e1', 'name': 'A'}]}), 200);
    final r = registry(CloudProvider.api, 'https://api.x.com/bovitrace', 'tk');
    expect(await r.test(const CloudRegistryConfig(baseUrl: 'https://api.x.com/bovitrace', token: 'tk')),
        isA<Success<int>>().having((s) => s.value, 'records', 1));
    expect(requests.single.url.toString(), 'https://api.x.com/bovitrace/herd');
    expect(requests.single.headers['Authorization'], 'Bearer tk');
  });

  test('"Testar" explains a refused key', () async {
    answer = (_) => http.Response('{"error":"Permission denied"}', 401);
    final r = registry(CloudProvider.firebase, 'https://boi.firebaseio.com', 'bad');
    final result = await r.test(const CloudRegistryConfig(baseUrl: 'https://boi.firebaseio.com', token: 'bad', provider: CloudProvider.firebase));
    expect((result as Failure).message, startsWith('Chave recusada'));
  });

  test('the board receives port, TLS and the certificate with the new server', () {
    const s = AppSettings(
      brokerHost: 'x.emqxsl.com',
      username: 'u',
      password: 'p',
      topic: 'rastreador',
      radiusMeters: 500,
      alertPhone: '',
      mapProviderId: 'osm',
      brokerPort: 8883,
      brokerCa: '-----BEGIN CERTIFICATE-----\nAAA\n-----END CERTIFICATE-----',
    );
    final json = NetworkSetup.broker(s).toJson(7);
    expect(json['v'], 7);
    expect(json['mqtt'], {
      'host': 'x.emqxsl.com',
      'user': 'u',
      'pass': 'p',
      'port': 8883,
      'tls': true,
      'ca': '-----BEGIN CERTIFICATE-----\nAAA\n-----END CERTIFICATE-----',
    });
    expect(jsonEncode(json), contains(r'-----BEGIN CERTIFICATE-----\nAAA'), reason: 'line breaks travel escaped');
  });
}
