import 'dart:async';

import 'package:app/app/core/constants/app_constants.dart';
import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/time/clock.dart';
import 'package:app/app/domain/entities/device_ack.dart';
import 'package:app/app/domain/entities/device_message.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/geofence.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/domain/entities/network_report.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/domain/repositories/herd_registry.dart';
import 'package:app/app/domain/services/herd_monitor.dart';
import 'package:app/app/domain/usecases/herd/manage_herd.dart';
import 'package:app/app/domain/usecases/telemetry/device_outputs.dart';
import 'package:app/app/domain/usecases/telemetry/send_device_command.dart';
import 'package:app/app/domain/usecases/telemetry/watch_telemetry.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// How an animal is doing, for colors and filters.
enum TrackerHealth { online, outside, silent, waiting }

/// An animal as the screens show it.
class TrackerView extends Equatable {
  const TrackerView({
    required this.tracker,
    required this.live,
    this.area,
    this.team,
    this.check,
    this.ports,
    this.network,
    this.networkAt,
    required this.health,
  });

  final Tracker tracker;
  final TrackerLive live;
  final Area? area;
  final Team? team;
  final GeofenceCheck? check;

  /// GPIO map reported by the board (`null` until it reports).
  final PortMap? ports;

  /// Last network report of the board ("Status da rede") and when it came.
  final NetworkReport? network;
  final DateTime? networkAt;
  final TrackerHealth health;

  String get id => tracker.id;
  List<OutputState> get outputs => ports?.used ?? const [];

  @override
  List<Object?> get props => [tracker, live, area, team, check, ports, network, networkAt, health];
}

class HerdState extends Equatable {
  const HerdState({
    this.trackers = const [],
    this.discovered = const [],
    this.areas = const [],
    this.teams = const [],
    this.setup = const {},
    this.users = const [],
    this.supervision = const [],
    this.registrySynced = false,
    this.loaded = false,
    this.notice,
    this.noticeId = 0,
  });

  final List<TrackerView> trackers;

  /// Boards seen on the broker but not added to the app yet.
  final List<DeviceInfo> discovered;
  final List<Area> areas;
  final List<Team> teams;

  /// Network setup sent to the boards: device id -> last status
  /// ("enviado", "applying", "ok", "rolled_back", "failed").
  final Map<String, String> setup;

  /// People allowed to use the app and their profiles (set by the Admin).
  final List<UserAccess> users;

  /// Phones that receive the SMS of every board (set by a manager or the Admin).
  final List<String> supervision;

  /// The shared register has been received on this connection (until then the
  /// boards' configs and the profiles are not touched).
  final bool registrySynced;
  final bool loaded;
  final String? notice;
  final int noticeId;

  int count(TrackerHealth h) => trackers.where((t) => t.health == h).length;

  TrackerView? byId(String id) {
    for (final t in trackers) {
      if (t.id == id) return t;
    }
    return null;
  }

  Team? teamById(String? id) {
    if (id == null) return null;
    for (final t in teams) {
      if (t.id == id) return t;
    }
    return null;
  }

  UserAccess? userByEmail(String email) {
    final key = UserAccess.keyOf(email);
    for (final u in users) {
      if (u.id == key) return u;
    }
    return null;
  }

  Area? areaById(String? id) {
    if (id == null) return null;
    for (final a in areas) {
      if (a.id == id) return a;
    }
    return null;
  }

  @override
  List<Object?> get props =>
      [trackers, discovered, areas, teams, setup, users, supervision, registrySynced, loaded, notice, noticeId];
}

/// The herd for the whole app: registered animals with their live data,
/// boards discovered on the broker, areas, and the monitoring rules (events
/// on [events]). Independent of any screen.
class HerdSession extends Cubit<HerdState> {
  HerdSession({
    required WatchTelemetry watchTelemetry,
    required TelemetrySession telemetry,
    required LoadHerd loadHerd,
    required SaveTracker saveTracker,
    required RemoveTracker removeTracker,
    required SaveArea saveArea,
    required RemoveArea removeArea,
    required SaveTeam saveTeam,
    required RemoveTeam removeTeam,
    required SendDeviceCommand sendCommand,
    required PublishOutputs publishOutputs,
    required PublishSetup publishSetup,
    required FollowDevices followDevices,
    required HerdRegistry registry,
    required SettingsStore settings,
    required HerdMonitor monitor,
    Clock clock = const SystemClock(),
    Duration tick = AppConstants.monitorTick,
  })  : _telemetry = telemetry,
        _loadHerd = loadHerd,
        _saveTracker = saveTracker,
        _removeTracker = removeTracker,
        _saveArea = saveArea,
        _removeArea = removeArea,
        _saveTeam = saveTeam,
        _removeTeam = removeTeam,
        _sendCommand = sendCommand,
        _publishOutputs = publishOutputs,
        _publishSetup = publishSetup,
        _followDevices = followDevices,
        _registry = registry,
        _settings = settings,
        _monitor = monitor,
        _clock = clock,
        super(const HerdState()) {
    _subscriptions = [
      watchTelemetry.deviceMessages.listen(_onMessage),
      registry.changes.listen(_onRegistry),
      telemetry.stream.listen(_onConnection),
      settings.stream.listen((_) => _applyScope()),
    ];
    _ticker = Timer.periodic(tick, (_) => _onTick());
  }

  final TelemetrySession _telemetry;
  final LoadHerd _loadHerd;
  final SaveTracker _saveTracker;
  final RemoveTracker _removeTracker;
  final SaveArea _saveArea;
  final RemoveArea _removeArea;
  final SaveTeam _saveTeam;
  final RemoveTeam _removeTeam;
  final SendDeviceCommand _sendCommand;
  final PublishOutputs _publishOutputs;
  final PublishSetup _publishSetup;
  final FollowDevices _followDevices;
  final HerdRegistry _registry;
  final SettingsStore _settings;
  final HerdMonitor _monitor;
  final Clock _clock;
  late final List<StreamSubscription<Object?>> _subscriptions;
  late final Timer _ticker;
  final StreamController<TrackerEvent> _events = StreamController.broadcast();

  final Map<String, Tracker> _trackers = {};
  final Map<String, Area> _areas = {};
  final Map<String, TrackerLive> _live = {};
  final Map<String, Team> _teams = {};
  final Map<String, PortMap> _ports = {};
  final Map<String, (NetworkReport, DateTime)> _net = {};
  final Map<String, String> _setup = {};
  final Map<String, UserAccess> _users = {};
  List<String> _supervision = const [];
  bool _registrySynced = false;

  /// Records received from the shared register on this connection (the others
  /// are pushed: first use of the register, or offline edits).
  final Set<String> _fromRegistry = {};
  Timer? _pushTimer;
  bool _connected = false;
  Set<String>? _followed;

  /// Area, left-area, returned and offline events of every animal.
  Stream<TrackerEvent> get events => _events.stream;

  Future<void> load() async {
    final (trackers, areas, teams) = await _loadHerd();
    _teams
      ..clear()
      ..addEntries(teams.map((t) => MapEntry(t.id, t)));
    _trackers
      ..clear()
      ..addEntries(trackers.map((t) => MapEntry(t.id, t)));
    _areas
      ..clear()
      ..addEntries(areas.map((a) => MapEntry(a.id, a)));
    _emit(loaded: true);
    await _registry.start();
    await _applyScope();
  }

  AppSettings get _cfg => _settings.state;

  /// Animals this phone works with: all (manager) or the team's (employee).
  Iterable<Tracker> get _scope =>
      _cfg.isEmployee ? _trackers.values.where((t) => t.teamId == _cfg.teamId) : _trackers.values;

  /// Employees only receive their team's boards (scales to big herds).
  Future<void> _applyScope() async {
    final ids = _cfg.isEmployee ? _scope.map((t) => t.id).toSet() : null;
    final same = (ids == null && _followed == null) ||
        (ids != null && _followed != null && ids.length == _followed!.length && ids.containsAll(_followed!));
    if (!same) {
      _followed = ids;
      await _followDevices(ids);
    }
    _emit();
  }

  // ---------------------------------------------------------------- shared register

  void _onConnection(TelemetryState s) {
    final connected = s.status.isConnected;
    if (connected && !_connected) {
      _fromRegistry.clear();
      _registrySynced = false;
      _pushTimer?.cancel();
      // Whatever the register did not send back in a few seconds is pushed.
      _pushTimer = Timer(registrySyncDelay, _onRegistrySynced);
    }
    _connected = connected;
  }

  /// Time the register takes to arrive after connecting (retained messages).
  static const registrySyncDelay = Duration(seconds: 6);

  Future<void> _onRegistrySynced() async {
    if (!_connected || isClosed) return;
    _registrySynced = true;
    _emit();
    await _pushMissing();
  }

  Future<void> _pushMissing() async {
    if (!_connected || !_cfg.canManage) return;
    for (final a in _areas.values) {
      if (!_fromRegistry.contains('a/${a.id}')) await _registry.putArea(a);
    }
    for (final t in _teams.values) {
      if (!_fromRegistry.contains('e/${t.id}')) await _registry.putTeam(t);
    }
    for (final t in _trackers.values) {
      if (!_fromRegistry.contains('t/${t.id}')) await _registry.putTracker(t);
    }
  }

  Future<void> _onRegistry(RegistryChange c) async {
    switch (c) {
      case TrackerChanged(:final id, :final tracker):
        _fromRegistry.add('t/$id');
        if (tracker == null) {
          if (_trackers.remove(id) != null) {
            _monitor.forget(id);
            await _removeTracker(id);
          }
        } else if (_trackers[id] != tracker) {
          final previous = _trackers[id];
          _trackers[id] = tracker;
          await _saveTracker(tracker);
          if (previous?.areaId != tracker.areaId) {
            _publish(_monitor.onAreaChanged(tracker: tracker, area: _areas[tracker.areaId]));
          }
        }
      case AreaChanged(:final id, :final area):
        _fromRegistry.add('a/$id');
        if (area == null) {
          if (_areas.remove(id) != null) await _removeArea(id);
        } else if (_areas[id] != area) {
          _areas[id] = area;
          await _saveArea(area);
        }
      case TeamChanged(:final id, :final team):
        _fromRegistry.add('e/$id');
        if (team == null) {
          if (_teams.remove(id) != null) await _removeTeam(id);
        } else if (_teams[id] != team) {
          _teams[id] = team;
          await _saveTeam(team);
        }
      case UserChanged(:final id, :final user):
        user == null ? _users.remove(id) : _users[id] = user;
      case SupervisionChanged(:final phones):
        _supervision = List.unmodifiable(phones);
    }
    await _applyScope();
  }

  Future<void> _share(Future<Result<void>> Function() put) async {
    final r = await put();
    if (r case Failure(:final message)) _emit(notice: 'Salvo neste celular; não foi possível compartilhar ($message)');
  }

  // ---------------------------------------------------------------- broker

  void _onMessage(DeviceMessage m) {
    final id = m.deviceId;
    final live = _live[id] ?? const TrackerLive();
    switch (m) {
      case DeviceInfoReceived(:final info):
        _live[id] = live.copyWith(info: info);
      case DeviceStatusReceived(:final online, :final network):
        _live[id] = live.copyWith(online: online, network: network);
        final t = _trackers[id];
        if (!online && t != null) _publish(_monitor.onOffline(tracker: t, now: _clock.now()));
      case DevicePositionReceived(:final position, :final receivedAt):
        _live[id] = live.copyWith(position: position, positionAt: receivedAt, online: true);
        final t = _trackers[id];
        if (t != null) _publish(_monitor.onPosition(tracker: t, area: _areas[t.areaId], position: position, at: receivedAt));
      case DeviceAckReceived(:final ack):
        if (ack.command == 'sms') _emit(notice: smsNotice(_nameOf(id), ack));
        if (ack.command == 'setup') {
          _setup[id] = ack.status;
          if (ack.status == 'ok' || ack.status == 'rolled_back') {
            unawaited(_publishSetup.clear(root: _telemetry.state.topic, deviceId: id));
          }
          if (ack.status == 'rolled_back') _emit(notice: '${_nameOf(id)}: a placa não conectou com a rede nova e voltou para a anterior');
          _emit();
        }
        return;
      case DeviceNetworkReport(:final report, :final receivedAt):
        if (report == null) return;
        _net[id] = (report, receivedAt);
        if (_trackers.containsKey(id)) {
          _emit(notice: '${_nameOf(id)}: ${report.summary.isEmpty ? 'status da rede recebido' : report.summary}');
          return;
        }
      case DevicePortsReceived(:final ports):
        _ports[id] = ports;
    }
    _emit();
  }

  void _onTick() {
    if (isClosed) return;
    final events = _monitor.checkSilence(
      trackers: _scope,
      now: _clock.now(),
      connected: _telemetry.state.status.isConnected,
    );
    events.forEach(_publish);
    _emit(); // refreshes "updated x ago" and silent animals
  }

  void _publish(TrackerEvent? event) {
    if (event != null && !_events.isClosed) _events.add(event);
  }

  String _nameOf(String id) => _trackers[id]?.name ?? 'rastreador ${shortDeviceId(id)}';

  /// Position last reported by any board (also boards not added yet).
  GeoPoint? livePosition(String id) => _live[id]?.position;

  /// User-facing text (Portuguese) for an SMS acknowledgment of a board.
  static String smsNotice(String animal, DeviceAck ack) {
    final d = ack.detail;
    if (ack.status == 'partial') {
      final to = RegExp(r'\*{3}\d+(, \*{3}\d+)*').firstMatch(d)?.group(0);
      return '$animal: a placa enviou o SMS só para ${to ?? 'parte dos números'}; os outros falharam';
    }
    if (!ack.ok) return '$animal: a placa não conseguiu enviar o SMS (${ack.detail})';
    final to = RegExp(r'\*{3}\d+(, \*{3}\d+)*').firstMatch(d)?.group(0);
    final suffix = to == null ? '' : ' para $to';
    if (d.contains('geofence alert')) return '$animal: a placa enviou o SMS de alerta (saiu da área)$suffix';
    if (d.contains('4G connection')) return '$animal: a placa enviou o SMS de conexão ao 4G$suffix';
    if (d.contains('test SMS')) return '$animal: a placa enviou o SMS de teste$suffix';
    if (d.contains('settings')) return '$animal: a placa enviou o SMS com a nova configuração$suffix';
    return '$animal: a placa enviou um SMS$suffix';
  }

  // ---------------------------------------------------------------- state

  TrackerHealth _health(Tracker t, TrackerLive live) {
    final now = _clock.now();
    final seen = live.positionAt;
    final stale = seen != null && now.difference(seen) >= _monitor.offlineThreshold;
    if (live.online == false || stale) return TrackerHealth.silent;
    if (_monitor.isOutside(t.id)) return TrackerHealth.outside;
    if (seen != null || live.online == true) return TrackerHealth.online;
    return TrackerHealth.waiting;
  }

  void _emit({bool? loaded, String? notice}) {
    if (isClosed) return;
    final views = [
      for (final t in _scope)
        TrackerView(
          tracker: t,
          live: _live[t.id] ?? const TrackerLive(),
          area: _areas[t.areaId],
          team: _teams[t.teamId],
          check: _monitor.lastCheck(t.id),
          ports: _ports[t.id],
          network: _net[t.id]?.$1,
          networkAt: _net[t.id]?.$2,
          health: _health(t, _live[t.id] ?? const TrackerLive()),
        ),
    ]..sort((a, b) => a.tracker.name.toLowerCase().compareTo(b.tracker.name.toLowerCase()));
    final discovered = [
      if (_cfg.canManage)
        for (final e in _live.entries)
          if (!_trackers.containsKey(e.key) && e.value.online != false) e.value.info ?? DeviceInfo(id: e.key),
    ];
    final teams = _teams.values.toList()..sort((a, b) => a.name.toLowerCase().compareTo(b.name.toLowerCase()));
    final areas = _areas.values.toList()..sort((a, b) => a.name.toLowerCase().compareTo(b.name.toLowerCase()));
    final users = _users.values.toList()..sort((a, b) => a.email.compareTo(b.email));
    emit(HerdState(
      setup: Map.unmodifiable(_setup),
      users: users,
      supervision: _supervision,
      registrySynced: _registrySynced,
      trackers: views,
      discovered: discovered,
      areas: areas,
      teams: teams,
      loaded: loaded ?? state.loaded,
      notice: notice ?? state.notice,
      noticeId: notice == null ? state.noticeId : state.noticeId + 1,
    ));
  }

  // ---------------------------------------------------------------- actions

  int nextColor() => _trackers.length;

  /// Adds a discovered board as an animal (optionally creating its area).
  Future<void> addTracker({
    required String id,
    required String name,
    required int colorIndex,
    Area? area,
    String? areaId,
    String? teamId,
  }) async {
    if (area != null) {
      await _saveArea(area);
      _areas[area.id] = area;
      await _share(() => _registry.putArea(area));
    }
    final tracker = Tracker(
      id: id,
      name: name.trim(),
      colorIndex: colorIndex,
      areaId: area?.id ?? areaId,
      teamId: teamId,
      createdAt: _clock.now(),
    );
    await _saveTracker(tracker);
    _trackers[id] = tracker;
    await _share(() => _registry.putTracker(tracker));
    _publish(_monitor.onAreaChanged(tracker: tracker, area: _areas[tracker.areaId]));
    await _applyScope();
    _emit(notice: '${tracker.name} adicionado ao rebanho');
  }

  Future<void> updateTracker(Tracker tracker) async {
    final previous = _trackers[tracker.id];
    await _saveTracker(tracker);
    _trackers[tracker.id] = tracker;
    await _share(() => _registry.putTracker(tracker));
    if (previous?.areaId != tracker.areaId) {
      _publish(_monitor.onAreaChanged(tracker: tracker, area: _areas[tracker.areaId]));
    }
    _emit();
  }

  Future<void> removeTracker(String id) async {
    final name = _nameOf(id);
    await _removeTracker(id);
    _trackers.remove(id);
    _monitor.forget(id);
    await _share(() => _registry.removeTracker(id));
    _emit(notice: '$name removido do rebanho');
  }

  Future<void> saveArea(Area area) async {
    await _saveArea(area);
    _areas[area.id] = area;
    await _share(() => _registry.putArea(area));
    for (final t in _trackers.values.where((t) => t.areaId == area.id)) {
      _publish(_monitor.onAreaChanged(tracker: t, area: area));
    }
    _emit();
  }

  Future<void> removeArea(String id) async {
    await _removeArea(id);
    _areas.remove(id);
    await _share(() => _registry.removeArea(id));
    for (final t in _trackers.values.where((t) => t.areaId == id).toList()) {
      _trackers[t.id] = t.copyWith(clearArea: true);
      _monitor.onAreaChanged(tracker: _trackers[t.id]!);
      await _share(() => _registry.putTracker(_trackers[t.id]!));
    }
    _emit();
  }

  Future<void> saveTeam(Team team) async {
    await _saveTeam(team);
    _teams[team.id] = team;
    await _share(() => _registry.putTeam(team));
    _emit();
  }

  Future<void> removeTeam(String id) async {
    await _removeTeam(id);
    _teams.remove(id);
    await _share(() => _registry.removeTeam(id));
    for (final t in _trackers.values.where((t) => t.teamId == id).toList()) {
      _trackers[t.id] = t.copyWith(clearTeam: true);
      await _share(() => _registry.putTracker(_trackers[t.id]!));
    }
    await _applyScope();
  }

  /// Puts these animals in [teamId] (`null` = no team). The boards receive the
  /// team's phone over the air (DeviceConfigSync) – nothing to do on the animal.
  Future<void> assignTeam(Iterable<String> trackerIds, String? teamId) async {
    var n = 0;
    for (final id in trackerIds) {
      final t = _trackers[id];
      if (t == null || t.teamId == teamId) continue;
      final next = teamId == null ? t.copyWith(clearTeam: true) : t.copyWith(teamId: teamId);
      _trackers[id] = next;
      await _saveTracker(next);
      await _share(() => _registry.putTracker(next));
      n++;
    }
    await _applyScope();
    final name = _teams[teamId]?.name;
    _emit(notice: n == 0 ? 'Nada mudou' : '$n animal(is) ${name == null ? 'sem equipe' : 'na equipe $name'}');
  }

  // ---------------------------------------------------------------- people

  /// Phones that receive the SMS of every board (manager/Admin). Each board
  /// gets them over the air with its config (DeviceConfigSync).
  Future<void> saveSupervision(List<String> phones) async {
    final clean = <String>{
      for (final p in phones)
        if (p.isNotEmpty) p,
    }.toList();
    _supervision = List.unmodifiable(clean);
    await _share(() => _registry.putSupervision(clean));
    _emit(notice: clean.isEmpty ? 'Supervisão sem celulares' : 'Supervisão: ${clean.length} celular(es) recebem todos os alertas');
  }

  /// Adds or changes a person's profile (Admin).
  Future<Result<void>> saveUser(UserAccess user) async {
    final before = _users[user.id];
    if (before?.role == AppRole.admin && user.role != AppRole.admin && _admins == 1) {
      return const Failure('É o único administrador: crie outro antes de mudar o perfil');
    }
    _users[user.id] = user;
    await _share(() => _registry.putUser(user));
    _emit();
    return const Success(null);
  }

  int get _admins => _users.values.where((u) => u.role == AppRole.admin).length;

  /// Removes a person (Admin). The last Admin cannot be removed or demoted.
  Future<Result<void>> removeUser(String id) async {
    final user = _users[id];
    if (user == null) return const Success(null);
    if (user.role == AppRole.admin && _admins == 1) {
      return const Failure('É o único administrador: crie outro antes de remover');
    }
    _users.remove(id);
    await _share(() => _registry.removeUser(id));
    _emit();
    return const Success(null);
  }

  /// Writes the whole register (areas, teams, animals, users, supervision) to
  /// [target] – a new server before a switch, or the active register after
  /// changing where the data lives. Returns the first failure, if any.
  Future<Result<void>> copyRegisterTo(HerdRegistry target) async {
    final results = <Result<void>>[
      for (final a in _areas.values) await target.putArea(a),
      for (final t in _teams.values) await target.putTeam(t),
      for (final t in _trackers.values) await target.putTracker(t),
      for (final u in _users.values) await target.putUser(u),
      await target.putSupervision(_supervision),
    ];
    return results.firstWhere((r) => r is Failure, orElse: () => const Success(null));
  }

  /// Copies everything to the register in use (after switching MQTT ⇄ cloud)
  /// and starts receiving from it.
  Future<Result<void>> migrateRegister() async {
    await _registry.start();
    return copyRegisterTo(_registry);
  }

  /// Removes the retained network setup of a board (cancelled server switch).
  Future<void> clearSetup(String id) async {
    await _publishSetup.clear(root: _telemetry.state.topic, deviceId: id);
    _setup.remove(id);
    _emit();
  }

  /// Sends network settings to every animal of this phone. Returns how many
  /// boards received them; each one confirms on its own (see [HerdState.setup]).
  Future<int> pushNetworkSetup(NetworkSetup setup) async {
    final version = _clock.now().millisecondsSinceEpoch ~/ 1000; // always grows
    var sent = 0;
    for (final t in _scope) {
      final r = await _publishSetup(root: _telemetry.state.topic, deviceId: t.id, setup: setup, version: version);
      if (r is Success) {
        _setup[t.id] = 'enviado';
        sent++;
      }
    }
    _emit(notice: sent == 0 ? 'Conecte-se ao servidor para enviar' : 'Rede enviada para $sent placa(s)');
    return sent;
  }

  // ---------------------------------------------------------------- outputs

  /// Sends the output list of one board (it validates the ports itself and
  /// reports them back on `ports`).
  Future<Result<void>> setOutputs(String id, List<OutputSpec> outputs) async {
    final r = await _publishOutputs(root: _telemetry.state.topic, deviceId: id, outputs: outputs);
    if (r is Success) _emit(notice: 'Saídas de ${_nameOf(id)} enviadas para a placa');
    return r;
  }

  /// Turns an output on/off on one animal ([trackerId]) or on every animal of
  /// this phone that has an output with the same command. Returns how many
  /// boards received the command.
  Future<int> switchOutput({required String command, String? trackerId, int? pulseSeconds}) async {
    final payload = pulseSeconds != null && pulseSeconds > 0 ? '$command:$pulseSeconds' : command;
    final targets = trackerId != null
        ? [trackerId]
        : [
            for (final t in _scope)
              if ((_ports[t.id]?.used ?? const <OutputState>[])
                  .any((o) => o.spec.onCommand == command || o.spec.offCommand == command))
                t.id,
          ];
    var sent = 0;
    for (final id in targets) {
      if (await sendCommand(id, payload) is Success) sent++;
    }
    return sent;
  }

  /// Sends a command to one board (ligarLed, statusRede, testeSms...).
  Future<Result<void>> sendCommand(String id, String command) =>
      _sendCommand(root: _telemetry.state.topic, deviceId: id, command: command);

  @override
  Future<void> close() async {
    _ticker.cancel();
    _pushTimer?.cancel();
    for (final s in _subscriptions) {
      await s.cancel();
    }
    await _events.close();
    return super.close();
  }
}
