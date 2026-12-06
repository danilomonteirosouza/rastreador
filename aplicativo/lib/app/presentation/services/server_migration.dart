import 'dart:async';
import 'dart:convert';

import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/logging/logger.dart';
import 'package:app/app/core/time/clock.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/entities/device_config.dart';
import 'package:app/app/domain/entities/device_message.dart';
import 'package:app/app/domain/repositories/herd_registry.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';
import 'package:app/app/domain/usecases/alerts/publish_device_config.dart';
import 'package:app/app/domain/usecases/telemetry/device_outputs.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

enum MigrationStep { idle, testing, copying, sending, waiting, switching, rollingBack, done, failed }

/// Where each board is in the switch.
enum BoardMove {
  /// Online: received the new server and must show up on it.
  waiting,

  /// Seen on the new server.
  arrived,

  /// Offline now: follows later (the new server stays saved for it on the old one).
  later,

  /// Refused or could not connect to the new server (it went back by itself).
  failed,
}

class MigrationState extends Equatable {
  const MigrationState({this.step = MigrationStep.idle, this.boards = const {}, this.message = ''});

  final MigrationStep step;
  final Map<String, BoardMove> boards;
  final String message;

  bool get running => !const [MigrationStep.idle, MigrationStep.done, MigrationStep.failed].contains(step);
  int count(BoardMove m) => boards.values.where((b) => b == m).length;

  MigrationState copyWith({MigrationStep? step, Map<String, BoardMove>? boards, String? message}) =>
      MigrationState(step: step ?? this.step, boards: boards ?? this.boards, message: message ?? this.message);

  @override
  List<Object?> get props => [step, boards, message];
}

/// Moves the app AND every board to another MQTT server, without touching
/// the animals:
///  1. connects to the new server with a second client (wrong address,
///     password or certificate stops here, nothing changed);
///  2. copies the register, the boards' configs and outputs to it;
///  3. sends the new server to the boards (each one applies it with its own
///     safety net) and waits for every online board to show up there;
///  4. only then switches the app.
/// If an online board does not make it, the switch is undone: boards already
/// on the new server are sent back and the pending orders are cancelled.
class ServerMigration extends Cubit<MigrationState> {
  ServerMigration({
    required TelemetryRepositoryFactory probeFactory,
    required HerdRegistryOnBroker registryOnBroker,
    required TelemetrySession telemetry,
    required HerdSession herd,
    required SettingsStore settings,
    required Map<String, DeviceConfig> Function() deviceConfigs,
    required Logger logger,
    Clock clock = const SystemClock(),
    this.arrivalTimeout = const Duration(minutes: 4),
  })  : _probeFactory = probeFactory,
        _registryOnBroker = registryOnBroker,
        _telemetry = telemetry,
        _herd = herd,
        _settings = settings,
        _deviceConfigs = deviceConfigs,
        _logger = logger,
        _clock = clock,
        super(const MigrationState());

  final TelemetryRepositoryFactory _probeFactory;
  final HerdRegistryOnBroker _registryOnBroker;
  final TelemetrySession _telemetry;
  final HerdSession _herd;
  final SettingsStore _settings;
  final Map<String, DeviceConfig> Function() _deviceConfigs;
  final Logger _logger;
  final Clock _clock;

  /// A board needs ~1 min to reconnect over 4G and gives up after 2 min (then
  /// it goes back by itself), so after this every board has decided.
  final Duration arrivalTimeout;

  static bool sameServer(AppSettings a, AppSettings b) =>
      a.brokerHost.trim().toLowerCase() == b.brokerHost.trim().toLowerCase() &&
      a.brokerPort == b.brokerPort &&
      a.username == b.username &&
      a.password == b.password &&
      a.brokerTls == b.brokerTls &&
      a.brokerCa == b.brokerCa;

  void _set(MigrationStep step, String message, [Map<String, BoardMove>? boards]) {
    if (isClosed) return;
    _logger.info('Server switch: ${step.name} – $message');
    emit(state.copyWith(step: step, message: message, boards: boards));
  }

  Future<void> run(AppSettings target) async {
    if (state.running) return;
    final current = _settings.state;
    if (sameServer(current, target)) {
      _set(MigrationStep.failed, 'É o mesmo servidor em uso.');
      return;
    }
    final root = current.topic; // the boards' topic root never changes

    // 1. The new server must accept us before anything else changes.
    _set(MigrationStep.testing, 'Conectando no servidor novo...', const {});
    final probe = _probeFactory();
    final probeResult = await probe.connect(target.copyWith(topic: root).brokerConfig);
    if (probeResult case Failure(:final message)) {
      await probe.dispose();
      _set(MigrationStep.failed, 'O servidor novo recusou a conexão: $message\nNada foi alterado.');
      return;
    }

    try {
      final trackers = _herd.state.trackers;
      final online = {
        for (final t in trackers)
          if (t.live.online == true && t.health != TrackerHealth.silent) t.id,
      };
      if (online.isNotEmpty && !_telemetry.state.status.isConnected) {
        _set(MigrationStep.failed, 'Conecte-se ao servidor atual primeiro: é por ele que as placas recebem o novo.');
        return;
      }
      final boards = {for (final t in trackers) t.id: online.contains(t.id) ? BoardMove.waiting : BoardMove.later};

      // 2. Everything the boards and the phones need, already on the new server.
      _set(MigrationStep.copying, 'Copiando cadastro e configuração das placas...', boards);
      if (current.dataSource == DataSource.mqtt) {
        final copied = await _herd.copyRegisterTo(_registryOnBroker(probe, root));
        if (copied case Failure(:final message)) {
          _set(MigrationStep.failed, 'Não foi possível copiar o cadastro: $message\nNada foi alterado.');
          return;
        }
      }
      final publishConfig = PublishDeviceConfig(probe);
      for (final e in _deviceConfigs().entries) {
        await publishConfig(root, e.key, e.value);
      }
      final publishOutputs = PublishOutputs(probe);
      for (final t in trackers) {
        if (t.outputs.isNotEmpty) await publishOutputs(root: root, deviceId: t.id, outputs: [for (final o in t.outputs) o.spec]);
      }

      if (trackers.isEmpty) {
        await _switchApp(target);
        _set(MigrationStep.done, 'Servidor trocado. Nenhuma placa para migrar.');
        return;
      }

      // 3. The boards move by themselves (retained: offline ones follow when they come back).
      _set(MigrationStep.sending, 'Enviando o servidor novo para as placas...', boards);
      await _herd.pushNetworkSetup(NetworkSetup.broker(target));
      if (online.isEmpty) {
        await _switchApp(target);
        _set(MigrationStep.done,
            'Servidor trocado. Nenhuma placa estava conectada: cada uma passa para o servidor novo quando voltar.', boards);
        return;
      }

      _set(MigrationStep.waiting, 'Aguardando as placas no servidor novo (até ${arrivalTimeout.inMinutes} min)...', boards);
      final outcome = await _waitBoards(probe, boards);

      if (outcome.values.any((b) => b == BoardMove.waiting || b == BoardMove.failed)) {
        await _rollBack(probe, root, current, outcome);
        return;
      }

      // 4. Every online board is there: the old server's orders (with the new
      // password) are no longer needed for them.
      _set(MigrationStep.switching, 'Todas as placas chegaram. Trocando o app...', outcome);
      for (final e in outcome.entries) {
        if (e.value == BoardMove.arrived) await _herd.clearSetup(e.key);
      }
      await _switchApp(target);
      final later = outcome.values.where((b) => b == BoardMove.later).length;
      _set(
        MigrationStep.done,
        'Servidor trocado: ${online.length} placa(s) já no servidor novo.'
        '${later == 0 ? '' : ' $later desligada(s) passam para ele quando voltarem.'}',
        outcome,
      );
    } finally {
      await probe.disconnect();
      await probe.dispose();
    }
  }

  /// Until every online board showed up on [probe] (any message from it), one
  /// refused/rolled back, or the timeout.
  Future<Map<String, BoardMove>> _waitBoards(TelemetryRepository probe, Map<String, BoardMove> boards) async {
    final moves = Map.of(boards);
    final done = Completer<void>();
    void update(String id, BoardMove move) {
      if (moves[id] != BoardMove.waiting) return;
      moves[id] = move;
      _set(MigrationStep.waiting, state.message, Map.of(moves));
      final pending = moves.values.any((m) => m == BoardMove.waiting);
      final failed = moves.values.any((m) => m == BoardMove.failed);
      if ((!pending || failed) && !done.isCompleted) done.complete();
    }

    final arrivals = probe.deviceMessages.listen((DeviceMessage m) => update(m.deviceId, BoardMove.arrived));
    final acks = _herd.stream.listen((h) {
      for (final e in h.setup.entries) {
        if (e.value == 'failed' || e.value == 'rolled_back') update(e.key, BoardMove.failed);
      }
    });
    await Future.any([done.future, Future<void>.delayed(arrivalTimeout)]);
    await arrivals.cancel();
    await acks.cancel();
    return moves;
  }

  /// Boards already on the new server go back to [previous]; the others keep
  /// (or return to) the old one, whose pending orders are cancelled.
  Future<void> _rollBack(TelemetryRepository probe, String root, AppSettings previous, Map<String, BoardMove> moves) async {
    _set(MigrationStep.rollingBack, 'Uma placa não chegou ao servidor novo. Desfazendo...', moves);
    final back = jsonEncode(NetworkSetup.broker(previous).toJson(_clock.now().millisecondsSinceEpoch ~/ 1000 + 1));
    for (final e in moves.entries) {
      if (e.value == BoardMove.arrived) {
        // Not retained: the board is connected and listening; no password left behind.
        await probe.publish('$root/${e.key}/setup', back);
      } else {
        await _herd.clearSetup(e.key);
      }
    }
    final missing = moves.values.where((m) => m == BoardMove.waiting || m == BoardMove.failed).length;
    _set(
      MigrationStep.failed,
      'Troca desfeita: $missing placa(s) não conectaram no servidor novo (sinal, certificado ou senha). '
      'As que já tinham passado voltam sozinhas ao servidor atual. O app continua no servidor atual.',
      moves,
    );
  }

  Future<void> _switchApp(AppSettings target) async {
    await _telemetry.disconnect();
    final applied = await _settings.apply(_settings.state.copyWith(
      brokerHost: target.brokerHost,
      brokerPort: target.brokerPort,
      brokerTls: target.brokerTls,
      brokerCa: target.brokerCa,
      brokerPresetId: target.brokerPresetId,
      username: target.username,
      password: target.password,
    ));
    await _telemetry.connect(applied.brokerConfig);
  }
}
