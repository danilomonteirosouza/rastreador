import 'dart:async';
import 'dart:convert';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/data/models/herd_json.dart';
import 'package:app/app/domain/entities/cloud_registry_config.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/domain/entities/server_presets.dart';
import 'package:app/app/domain/repositories/herd_registry.dart';
import 'package:http/http.dart' as http;

/// Kinds of records of the shared register (same names on MQTT and in the cloud).
const registryKinds = ['animais', 'areas', 'equipes', 'usuarios', 'ajustes'];

/// How one cloud service stores the records. Every record is a JSON object
/// with an "id"; [fetchAll] returns them by kind.
abstract interface class CloudBackend {
  Future<Map<String, List<Map<String, dynamic>>>> fetchAll(CloudRegistryConfig c);
  Future<http.Response> put(CloudRegistryConfig c, String kind, String id, Map<String, Object?> record);
  Future<http.Response> delete(CloudRegistryConfig c, String kind, String id);
}

/// The app's own REST contract:
///   GET    {base}/herd          -> {"animais":[..],"areas":[..],"equipes":[..],"usuarios":[..],"ajustes":[..]}
///   PUT    {base}/{kind}/{id}   body: the record
///   DELETE {base}/{kind}/{id}
///   Header Authorization: Bearer {token}
class RestApiBackend implements CloudBackend {
  const RestApiBackend(this._client);
  final http.Client _client;

  Map<String, String> _headers(CloudRegistryConfig c) =>
      {'Content-Type': 'application/json', if (c.token.isNotEmpty) 'Authorization': 'Bearer ${c.token}'};

  Uri _uri(CloudRegistryConfig c, String path) => Uri.parse('${c.base}/$path');

  @override
  Future<Map<String, List<Map<String, dynamic>>>> fetchAll(CloudRegistryConfig c) async {
    final r = await _client.get(_uri(c, 'herd'), headers: _headers(c));
    _check(r);
    final body = jsonDecode(r.body) as Map<String, dynamic>;
    return {
      for (final kind in registryKinds)
        kind: [for (final item in (body[kind] as List? ?? const [])) if (item is Map<String, dynamic>) item],
    };
  }

  @override
  Future<http.Response> put(CloudRegistryConfig c, String kind, String id, Map<String, Object?> record) =>
      _client.put(_uri(c, '$kind/${Uri.encodeComponent(id)}'), headers: _headers(c), body: jsonEncode(record));

  @override
  Future<http.Response> delete(CloudRegistryConfig c, String kind, String id) =>
      _client.delete(_uri(c, '$kind/${Uri.encodeComponent(id)}'), headers: _headers(c));
}

/// Firebase Realtime Database (REST): records under `/bovitrace/{kind}/{key}`,
/// `?auth={token}` (database secret or ID token). Keys cannot hold ".", so
/// e-mails are stored with "," in their place.
class FirebaseBackend implements CloudBackend {
  const FirebaseBackend(this._client);
  final http.Client _client;

  static String key(String id) => id.replaceAll('.', ',').replaceAll(RegExp(r'[#$\[\]/]'), '_');

  Uri _uri(CloudRegistryConfig c, String path) =>
      Uri.parse('${c.base}/bovitrace$path.json${c.token.isEmpty ? '' : '?auth=${Uri.encodeQueryComponent(c.token)}'}');

  @override
  Future<Map<String, List<Map<String, dynamic>>>> fetchAll(CloudRegistryConfig c) async {
    final r = await _client.get(_uri(c, ''));
    _check(r);
    final body = jsonDecode(r.body);
    return {
      for (final kind in registryKinds)
        kind: [
          if (body is Map<String, dynamic> && body[kind] is Map<String, dynamic>)
            for (final item in (body[kind] as Map<String, dynamic>).values)
              if (item is Map<String, dynamic>) item,
        ],
    };
  }

  @override
  Future<http.Response> put(CloudRegistryConfig c, String kind, String id, Map<String, Object?> record) =>
      _client.put(_uri(c, '/$kind/${key(id)}'), body: jsonEncode(record));

  @override
  Future<http.Response> delete(CloudRegistryConfig c, String kind, String id) => _client.delete(_uri(c, '/$kind/${key(id)}'));
}

/// Supabase (PostgREST): one table
///   create table bovitrace_registro (kind text, id text, data jsonb not null, primary key (kind, id));
/// headers `apikey` and `Authorization: Bearer` with the project key.
class SupabaseBackend implements CloudBackend {
  const SupabaseBackend(this._client);
  final http.Client _client;
  static const table = 'bovitrace_registro';

  Map<String, String> _headers(CloudRegistryConfig c, {bool upsert = false}) => {
        'Content-Type': 'application/json',
        'apikey': c.token,
        'Authorization': 'Bearer ${c.token}',
        if (upsert) 'Prefer': 'resolution=merge-duplicates,return=minimal',
      };

  @override
  Future<Map<String, List<Map<String, dynamic>>>> fetchAll(CloudRegistryConfig c) async {
    final r = await _client.get(Uri.parse('${c.base}/rest/v1/$table?select=kind,id,data'), headers: _headers(c));
    _check(r);
    final rows = jsonDecode(r.body) as List;
    final out = {for (final kind in registryKinds) kind: <Map<String, dynamic>>[]};
    for (final row in rows) {
      if (row is! Map<String, dynamic> || row['data'] is! Map<String, dynamic>) continue;
      out[row['kind']]?.add(row['data'] as Map<String, dynamic>);
    }
    return out;
  }

  @override
  Future<http.Response> put(CloudRegistryConfig c, String kind, String id, Map<String, Object?> record) => _client.post(
        Uri.parse('${c.base}/rest/v1/$table?on_conflict=kind,id'),
        headers: _headers(c, upsert: true),
        body: jsonEncode({'kind': kind, 'id': id, 'data': record}),
      );

  @override
  Future<http.Response> delete(CloudRegistryConfig c, String kind, String id) => _client.delete(
        Uri.parse('${c.base}/rest/v1/$table?kind=eq.${Uri.encodeQueryComponent(kind)}&id=eq.${Uri.encodeQueryComponent(id)}'),
        headers: _headers(c),
      );
}

class CloudHttpException implements Exception {
  const CloudHttpException(this.statusCode, this.body);
  final int statusCode;
  final String body;
  @override
  String toString() => 'HTTP $statusCode${body.isEmpty ? '' : ': ${body.length > 120 ? body.substring(0, 120) : body}'}';
}

void _check(http.Response r) {
  if (r.statusCode < 200 || r.statusCode >= 300) throw CloudHttpException(r.statusCode, r.body);
}

/// Shared register on a cloud service ([CloudProvider]: own API, Firebase or
/// Supabase). Changes made elsewhere are picked up every [pollEvery].
class CloudHerdRegistry implements HerdRegistry, CloudRegistryChecker {
  CloudHerdRegistry({
    required CloudRegistryConfig Function() config,
    required Logger logger,
    http.Client? client,
    this.pollEvery = const Duration(seconds: 60),
  })  : _config = config,
        _logger = logger,
        _client = client ?? http.Client();

  final CloudRegistryConfig Function() _config;
  final Logger _logger;
  final http.Client _client;
  final Duration pollEvery;
  final StreamController<RegistryChange> _changes = StreamController.broadcast();
  Timer? _timer;
  final Map<String, String> _snapshot = {}; // "kind/id" -> json

  static const _timeout = Duration(seconds: 20);

  CloudBackend _backend(CloudProvider p) => switch (p) {
        CloudProvider.api => RestApiBackend(_client),
        CloudProvider.firebase => FirebaseBackend(_client),
        CloudProvider.supabase => SupabaseBackend(_client),
      };

  @override
  Stream<RegistryChange> get changes => _changes.stream;

  @override
  Future<Result<int>> test(CloudRegistryConfig c) async {
    if (!c.isComplete) return const Failure('Informe o endereço (https://...)');
    try {
      final all = await _backend(c.provider).fetchAll(c).timeout(_timeout);
      return Success(all.values.fold(0, (n, l) => n + l.length));
    } catch (e) {
      return Failure(_explain(e), e);
    }
  }

  static String _explain(Object e) => switch (e) {
        CloudHttpException(statusCode: 401 || 403) => 'Chave recusada pelo serviço ($e)',
        CloudHttpException(statusCode: 404) => 'Endereço ou tabela não encontrados ($e)',
        CloudHttpException() => 'O serviço respondeu com erro ($e)',
        TimeoutException() => 'O serviço não respondeu a tempo',
        _ => 'Serviço indisponível: $e',
      };

  @override
  Future<void> start() async {
    _timer?.cancel();
    _snapshot.clear();
    await _poll();
    _timer = Timer.periodic(pollEvery, (_) => _poll());
  }

  void stop() => _timer?.cancel();

  Future<void> _poll() async {
    final c = _config();
    if (!c.isComplete) return;
    try {
      final all = await _backend(c.provider).fetchAll(c).timeout(_timeout);
      final seen = <String>{};
      void each(String kind, RegistryChange? Function(String id, Map<String, dynamic> j) make) {
        for (final item in all[kind] ?? const <Map<String, dynamic>>[]) {
          final id = item['id'];
          if (id is! String) continue;
          final key = '$kind/$id';
          seen.add(key);
          final json = jsonEncode(item);
          if (_snapshot[key] == json) continue;
          _snapshot[key] = json;
          final change = make(id, item);
          if (change != null) _changes.add(change);
        }
      }

      each('animais', (id, j) => TrackerChanged(id, HerdJson.trackerFrom(j)));
      each('areas', (id, j) => AreaChanged(id, HerdJson.areaFrom(j)));
      each('equipes', (id, j) => TeamChanged(id, HerdJson.teamFrom(j)));
      each('usuarios', (id, j) => UserChanged(id, HerdJson.userFrom(j)));
      each('ajustes', (id, j) => id == SupervisionChanged.supervisionId ? SupervisionChanged(HerdJson.supervisionFrom(j)) : null);
      for (final gone in _snapshot.keys.where((k) => !seen.contains(k)).toList()) {
        _snapshot.remove(gone);
        final slash = gone.indexOf('/');
        final kind = gone.substring(0, slash), id = gone.substring(slash + 1);
        _changes.add(switch (kind) {
          'animais' => TrackerChanged(id, null),
          'areas' => AreaChanged(id, null),
          'usuarios' => UserChanged(id, null),
          'ajustes' => const SupervisionChanged([]),
          _ => TeamChanged(id, null),
        });
      }
    } catch (e) {
      _logger.warn('Cloud register unreachable: $e');
    }
  }

  Future<Result<void>> _send(String kind, String id, [Map<String, Object?>? record]) async {
    final c = _config();
    if (!c.isComplete) return const Failure('Servidor em nuvem não configurado');
    try {
      final backend = _backend(c.provider);
      final r = await (record == null ? backend.delete(c, kind, id) : backend.put(c, kind, id, record)).timeout(_timeout);
      _check(r);
      return const Success(null);
    } catch (e) {
      return Failure(_explain(e), e);
    }
  }

  @override
  Future<Result<void>> putTracker(Tracker t) => _send('animais', t.id, HerdJson.tracker(t));
  @override
  Future<Result<void>> removeTracker(String id) => _send('animais', id);
  @override
  Future<Result<void>> putArea(Area a) => _send('areas', a.id, HerdJson.area(a));
  @override
  Future<Result<void>> removeArea(String id) => _send('areas', id);
  @override
  Future<Result<void>> putTeam(Team t) => _send('equipes', t.id, HerdJson.team(t));
  @override
  Future<Result<void>> removeTeam(String id) => _send('equipes', id);
  @override
  Future<Result<void>> putUser(UserAccess u) => _send('usuarios', u.id, HerdJson.user(u));
  @override
  Future<Result<void>> removeUser(String id) => _send('usuarios', id);
  @override
  Future<Result<void>> putSupervision(List<String> phones) =>
      _send('ajustes', SupervisionChanged.supervisionId, HerdJson.supervision(phones));
}
