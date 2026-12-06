import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/herd.dart';

/// JSON of the shared register (same format on MQTT and on the cloud API).
abstract final class HerdJson {
  static Map<String, Object?> tracker(Tracker t) => {
        'id': t.id,
        'name': t.name,
        'color': t.colorIndex,
        'area': t.areaId,
        'team': t.teamId,
        'created': t.createdAt.millisecondsSinceEpoch,
      };

  static Tracker? trackerFrom(Map<String, dynamic> j) {
    final id = j['id'], name = j['name'];
    if (id is! String || name is! String) return null;
    return Tracker(
      id: id,
      name: name,
      colorIndex: (j['color'] as num?)?.toInt() ?? 0,
      areaId: j['area'] as String?,
      teamId: j['team'] as String?,
      createdAt: DateTime.fromMillisecondsSinceEpoch((j['created'] as num?)?.toInt() ?? 0),
    );
  }

  static Map<String, Object?> area(Area a) =>
      {'id': a.id, 'name': a.name, 'lat': a.center.latitude, 'lng': a.center.longitude, 'radius_m': a.radiusMeters};

  static Area? areaFrom(Map<String, dynamic> j) {
    final id = j['id'], name = j['name'], lat = j['lat'], lng = j['lng'], r = j['radius_m'];
    if (id is! String || name is! String || lat is! num || lng is! num || r is! num) return null;
    final center = GeoPoint.tryCreate(lat.toDouble(), lng.toDouble());
    return center == null ? null : Area(id: id, name: name, center: center, radiusMeters: r.toDouble());
  }

  static Map<String, Object?> user(UserAccess u) =>
      {'id': u.id, 'email': u.email, 'name': u.name, 'role': u.role.name, 'team': u.teamId};

  static UserAccess? userFrom(Map<String, dynamic> j) {
    final email = j['email'], role = AppRole.values.asNameMap()[j['role']];
    if (email is! String || email.isEmpty || role == null) return null;
    return UserAccess(email: email, name: '${j['name'] ?? ''}', role: role, teamId: j['team'] as String?);
  }

  static Map<String, Object?> supervision(List<String> phones) => {'id': 'supervisao', 'phones': phones};

  static List<String> supervisionFrom(Map<String, dynamic>? j) =>
      [for (final p in (j?['phones'] as List? ?? const [])) if (p is String && p.isNotEmpty) p];

  static Map<String, Object?> team(Team t) => {'id': t.id, 'name': t.name, 'responsible': t.responsible, 'phone': t.phone};

  static Team? teamFrom(Map<String, dynamic> j) {
    final id = j['id'], name = j['name'];
    if (id is! String || name is! String) return null;
    return Team(id: id, name: name, responsible: '${j['responsible'] ?? ''}', phone: '${j['phone'] ?? ''}');
  }
}
