import 'dart:math';

import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Areas (pastures): name, center and radius.
class AreasController extends Cubit<int> {
  AreasController({required HerdSession herd})
      : _herd = herd,
        super(0);

  final HerdSession _herd;

  static String newId() => 'a${DateTime.now().millisecondsSinceEpoch.toRadixString(36)}${Random().nextInt(999)}';

  Future<void> save(Area area) => _herd.saveArea(area);
  Future<void> remove(String id) => _herd.removeArea(id);
  int countOf(String areaId) => _herd.state.trackers.where((t) => t.tracker.areaId == areaId).length;
}
