import 'dart:convert';

import 'package:app/app/domain/entities/geofence.dart';
import 'package:equatable/equatable.dart';

/// Alert settings of ONE board (retained on `<root>/<id>/config`): animal and
/// area names, SMS recipients and the area. The board keeps them only in memory.
class DeviceConfig extends Equatable {
  const DeviceConfig({this.name = '', this.area = '', this.smsTo = const [], this.fence});

  /// The board sends each SMS to at most this many numbers.
  static const maxRecipients = 4;

  final String name;
  final String area;

  /// Recipient digits (country + area code): the team's (or the general)
  /// phone plus the supervision phones. Empty = the board sends no SMS.
  final List<String> smsTo;
  final Geofence? fence;

  /// Team phone (or the general one when the animal has no team) first, then
  /// the supervision phones; repeated numbers once; at most [maxRecipients].
  static List<String> recipients({required String main, List<String> supervision = const []}) {
    final out = <String>[];
    for (final p in [main, ...supervision]) {
      if (p.isNotEmpty && !out.contains(p) && out.length < maxRecipients) out.add(p);
    }
    return out;
  }

  String toJson() => jsonEncode({
        'name': name,
        'area': area,
        'sms_to': smsTo,
        'fence': fence == null
            ? null
            : {
                'lat': fence!.center.latitude,
                'lng': fence!.center.longitude,
                'radius_m': fence!.radiusMeters.round(),
              },
      });

  @override
  List<Object?> get props => [name, area, smsTo, fence];
}
