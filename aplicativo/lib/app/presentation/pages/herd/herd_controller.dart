import 'package:app/app/presentation/services/herd_session.dart';
import 'package:equatable/equatable.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

enum HerdFilter { all, outside, silent, noTeam }

class HerdListState extends Equatable {
  const HerdListState({this.query = '', this.filter = HerdFilter.all, this.selection = const {}});

  final String query;
  final HerdFilter filter;

  /// Animals selected for a bulk action (team or area).
  final Set<String> selection;

  bool get selecting => selection.isNotEmpty;

  HerdListState copyWith({String? query, HerdFilter? filter, Set<String>? selection}) => HerdListState(
        query: query ?? this.query,
        filter: filter ?? this.filter,
        selection: selection ?? this.selection,
      );

  @override
  List<Object?> get props => [query, filter, selection];
}

/// Herd list screen: search, filters and bulk team/area assignment.
class HerdController extends Cubit<HerdListState> {
  HerdController({required HerdSession herd})
      : _herd = herd,
        super(const HerdListState());

  final HerdSession _herd;

  void search(String query) => emit(state.copyWith(query: query));
  void filterBy(HerdFilter filter) => emit(state.copyWith(filter: filter));

  void toggle(String id) {
    final next = Set.of(state.selection);
    next.contains(id) ? next.remove(id) : next.add(id);
    emit(state.copyWith(selection: next));
  }

  void selectAll(Iterable<String> ids) => emit(state.copyWith(selection: ids.toSet()));
  void clearSelection() => emit(state.copyWith(selection: const {}));

  List<TrackerView> visible(HerdState herd) {
    final q = state.query.trim().toLowerCase();
    return [
      for (final t in herd.trackers)
        if ((q.isEmpty || t.tracker.name.toLowerCase().contains(q) || t.id.contains(q)) &&
            switch (state.filter) {
              HerdFilter.all => true,
              HerdFilter.outside => t.health == TrackerHealth.outside,
              HerdFilter.silent => t.health == TrackerHealth.silent,
              HerdFilter.noTeam => t.tracker.teamId == null,
            })
          t,
    ];
  }

  Future<void> assignTeam(String? teamId) async {
    await _herd.assignTeam(state.selection, teamId);
    clearSelection();
  }

  Future<void> assignArea(String? areaId) async {
    for (final id in state.selection) {
      final t = _herd.state.byId(id)?.tracker;
      if (t == null) continue;
      await _herd.updateTracker(areaId == null ? t.copyWith(clearArea: true) : t.copyWith(areaId: areaId));
    }
    clearSelection();
  }
}
