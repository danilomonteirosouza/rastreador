import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

class CommandsState extends Equatable {
  const CommandsState({this.boardId, this.wholeHerd = false, this.notice, this.noticeId = 0});

  /// Board whose ports/outputs are shown.
  final String? boardId;

  /// Commands go to every animal with the same output (else only [boardId]).
  final bool wholeHerd;
  final String? notice;
  final int noticeId;

  CommandsState copyWith({String? boardId, bool? wholeHerd, String? notice}) => CommandsState(
        boardId: boardId ?? this.boardId,
        wholeHerd: wholeHerd ?? this.wholeHerd,
        notice: notice ?? this.notice,
        noticeId: notice == null ? noticeId : noticeId + 1,
      );

  @override
  List<Object?> get props => [boardId, wholeHerd, notice, noticeId];
}

/// Outputs (relays, sirens...) of each board: configure and switch them.
class CommandsController extends Cubit<CommandsState> {
  CommandsController({required HerdSession herd})
      : _herd = herd,
        super(CommandsState(boardId: _firstWithPorts(herd.state)));

  /// Opens on a board that reported its ports (has outputs), else the first one.
  static String? _firstWithPorts(HerdState s) {
    for (final t in s.trackers) {
      if (t.ports != null) return t.id;
    }
    return s.trackers.isEmpty ? null : s.trackers.first.id;
  }

  final HerdSession _herd;

  void selectBoard(String id) => emit(state.copyWith(boardId: id));
  void setWholeHerd(bool whole) => emit(state.copyWith(wholeHerd: whole));

  Future<void> switchOutput(OutputSpec spec, {required bool on, int? pulseSeconds}) async {
    final command = on ? spec.onCommand : spec.offCommand;
    final n = await _herd.switchOutput(command: command, trackerId: state.wholeHerd ? null : state.boardId, pulseSeconds: pulseSeconds);
    final what = '${spec.name} ${on ? 'ligar' : 'desligar'}';
    emit(state.copyWith(notice: n == 0 ? 'Não enviado: conecte-se ao servidor' : '$what: enviado para $n placa(s)'));
  }

  List<OutputSpec> _specs() => [for (final o in _herd.state.byId(state.boardId ?? '')?.outputs ?? const <OutputState>[]) o.spec];

  Future<void> saveOutput(OutputSpec spec, {OutputSpec? replacing}) async {
    final id = state.boardId;
    if (id == null) return;
    final list = _specs()..removeWhere((o) => o == replacing || o.pin == spec.pin || o.name == spec.name);
    final r = await _herd.setOutputs(id, [...list, spec]);
    if (r case Failure(:final message)) emit(state.copyWith(notice: message));
  }

  Future<void> removeOutput(OutputSpec spec) async {
    final id = state.boardId;
    if (id == null) return;
    await _herd.setOutputs(id, _specs()..remove(spec));
  }
}
