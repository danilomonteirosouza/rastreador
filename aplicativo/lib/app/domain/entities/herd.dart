import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/geofence.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:equatable/equatable.dart';

/// A pasture (named area). Several animals can share it.
class Area extends Equatable {
  const Area({required this.id, required this.name, required this.center, required this.radiusMeters});

  final String id;
  final String name;
  final GeoPoint center;
  final double radiusMeters;

  Geofence get geofence => Geofence(center: center, radiusMeters: radiusMeters);

  Area copyWith({String? name, GeoPoint? center, double? radiusMeters}) => Area(
        id: id,
        name: name ?? this.name,
        center: center ?? this.center,
        radiusMeters: radiusMeters ?? this.radiusMeters,
      );

  @override
  List<Object?> get props => [id, name, center, radiusMeters];
}

/// An animal registered in the app, identified by the id its board reports
/// (from the chip – the same firmware runs on every board).
class Tracker extends Equatable {
  const Tracker({
    required this.id,
    required this.name,
    required this.colorIndex,
    this.areaId,
    this.teamId,
    required this.createdAt,
  });

  /// Device id (e.g. "c82e183cf3c4").
  final String id;
  final String name;

  /// Index in the app palette (marker and card color).
  final int colorIndex;
  final String? areaId;

  /// Team (employee) responsible for this animal; its phone receives the alerts.
  final String? teamId;
  final DateTime createdAt;

  /// Last 4 characters, shown to tell boards apart (e.g. "f3c4").
  String get shortId => shortDeviceId(id);

  Tracker copyWith({
    String? name,
    int? colorIndex,
    String? areaId,
    bool clearArea = false,
    String? teamId,
    bool clearTeam = false,
  }) =>
      Tracker(
        id: id,
        name: name ?? this.name,
        colorIndex: colorIndex ?? this.colorIndex,
        areaId: clearArea ? null : (areaId ?? this.areaId),
        teamId: clearTeam ? null : (teamId ?? this.teamId),
        createdAt: createdAt,
      );

  @override
  List<Object?> get props => [id, name, colorIndex, areaId, teamId, createdAt];
}

String shortDeviceId(String id) => id.length > 4 ? id.substring(id.length - 4) : id;

/// What a board says about itself (rastreador/<id>/info).
class DeviceInfo extends Equatable {
  const DeviceInfo({required this.id, this.model = '', this.firmware = ''});

  final String id;
  final String model;
  final String firmware;

  @override
  List<Object?> get props => [id, model, firmware];
}

/// Live data of one board, as received from the broker.
class TrackerLive extends Equatable {
  const TrackerLive({this.position, this.positionAt, this.online, this.network = '', this.info});

  final GeoPoint? position;
  final DateTime? positionAt;

  /// Last status reported (`null` = unknown). The broker publishes
  /// "offline" (last will) when the board drops.
  final bool? online;
  final String network;
  final DeviceInfo? info;

  TrackerLive copyWith({GeoPoint? position, DateTime? positionAt, bool? online, String? network, DeviceInfo? info}) =>
      TrackerLive(
        position: position ?? this.position,
        positionAt: positionAt ?? this.positionAt,
        online: online ?? this.online,
        network: network ?? this.network,
        info: info ?? this.info,
      );

  @override
  List<Object?> get props => [position, positionAt, online, network, info];
}

/// A team: an employee responsible for a group of animals. Its phone receives
/// the SMS/WhatsApp alerts of those animals (set on every board, over the air).
/// A person allowed to use the app and their profile, kept in the shared
/// register by the Admin. The password never leaves the person's phone.
class UserAccess extends Equatable {
  const UserAccess({required this.email, this.name = '', required this.role, this.teamId});

  final String email;
  final String name;
  final AppRole role;

  /// Team of an employee.
  final String? teamId;

  String get id => keyOf(email);

  /// Register key of an e-mail (lowercase; only characters valid in MQTT topics).
  static String keyOf(String email) => email.trim().toLowerCase().replaceAll(RegExp(r'[^a-z0-9@._-]'), '_');

  UserAccess copyWith({String? name, AppRole? role, String? teamId, bool clearTeam = false}) => UserAccess(
        email: email,
        name: name ?? this.name,
        role: role ?? this.role,
        teamId: clearTeam ? null : teamId ?? this.teamId,
      );

  @override
  List<Object?> get props => [email, name, role, teamId];
}

class Team extends Equatable {
  const Team({required this.id, required this.name, this.responsible = '', this.phone = ''});

  final String id;
  final String name;
  final String responsible;

  /// Phone with country and area codes (digits).
  final String phone;

  Team copyWith({String? name, String? responsible, String? phone}) => Team(
        id: id,
        name: name ?? this.name,
        responsible: responsible ?? this.responsible,
        phone: phone ?? this.phone,
      );

  @override
  List<Object?> get props => [id, name, responsible, phone];
}

/// An output wired to a board (relay, siren, LED...), as configured in the app
/// and kept retained on `<root>/<id>/outputs`.
class OutputSpec extends Equatable {
  const OutputSpec({
    required this.name,
    required this.pin,
    this.activeLow = false,
    String? onCommand,
    String? offCommand,
    this.pulseSeconds = 0,
  })  : onCommand = onCommand ?? 'ligar$name',
        offCommand = offCommand ?? 'desligar$name';

  final String name;
  final int pin;
  final bool activeLow;
  final String onCommand;
  final String offCommand;

  /// > 0: the board turns it off by itself after this time.
  final int pulseSeconds;

  /// Command name from the output name: "Sirene da porteira" -> "SireneDaPorteira".
  static String commandWord(String name) {
    final words = name.trim().split(RegExp(r'\s+')).where((w) => w.isNotEmpty);
    const from = 'áàâãäéèêíìóòôõúùüçÁÀÂÃÉÊÍÓÔÕÚÇ';
    const to = 'aaaaaeeeiioooouuucAAAAEEIOOOUC';
    String plain(String w) => w.split('').map((c) {
          final i = from.indexOf(c);
          return i < 0 ? c : to[i];
        }).join().replaceAll(RegExp(r'[^A-Za-z0-9]'), '');
    return words.map((w) {
      final p = plain(w);
      return p.isEmpty ? '' : p[0].toUpperCase() + p.substring(1);
    }).join();
  }

  factory OutputSpec.named(String name, int pin, {bool activeLow = false, int pulseSeconds = 0}) {
    final word = commandWord(name);
    return OutputSpec(
      name: name.trim(),
      pin: pin,
      activeLow: activeLow,
      onCommand: 'ligar$word',
      offCommand: 'desligar$word',
      pulseSeconds: pulseSeconds,
    );
  }

  Map<String, Object?> toJson() => {
        'name': name,
        'pin': pin,
        'low': activeLow,
        'on': onCommand,
        'off': offCommand,
        'pulse_s': pulseSeconds,
      };

  @override
  List<Object?> get props => [name, pin, activeLow, onCommand, offCommand, pulseSeconds];
}

/// The port map a board reports (`<root>/<id>/ports`).
class PortMap extends Equatable {
  const PortMap({this.free = const [], this.used = const [], this.reserved = const {}});

  final List<int> free;
  final List<OutputState> used;

  /// pin -> what the board uses it for ("modem TX").
  final Map<int, String> reserved;

  @override
  List<Object?> get props => [free, used, reserved];
}

/// An output as the board reports it (configuration + current state).
class OutputState extends Equatable {
  const OutputState({required this.spec, this.on = false});

  final OutputSpec spec;
  final bool on;

  @override
  List<Object?> get props => [spec, on];
}
