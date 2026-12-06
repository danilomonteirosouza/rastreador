import 'dart:math';

import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/bovi_button.dart';
import 'package:app/app/presentation/shared/widgets/bovi_text_field.dart';
import 'package:flutter/material.dart';
import 'package:get_it/get_it.dart';

/// Opens the form to add a discovered board ([info]) or edit an animal ([view]).
Future<void> showTrackerForm(BuildContext context, {DeviceInfo? info, TrackerView? view, GeoPoint? position}) =>
    showModalBottomSheet<void>(
      context: context,
      isScrollControlled: true,
      backgroundColor: BoviColors.surface,
      shape: const RoundedRectangleBorder(borderRadius: BorderRadius.vertical(top: Radius.circular(BoviRadius.xl))),
      builder: (_) => Padding(
        padding: EdgeInsets.only(bottom: MediaQuery.of(context).viewInsets.bottom),
        child: _TrackerForm(info: info, view: view, position: position ?? view?.live.position),
      ),
    );

const _noArea = '';
const _newArea = '+';

class _TrackerForm extends StatefulWidget {
  const _TrackerForm({this.info, this.view, this.position});

  final DeviceInfo? info;
  final TrackerView? view;
  final GeoPoint? position;

  @override
  State<_TrackerForm> createState() => _TrackerFormState();
}

class _TrackerFormState extends State<_TrackerForm> {
  final herd = GetIt.instance<HerdSession>();
  late final _name = TextEditingController(text: widget.view?.tracker.name ?? '');
  late final _areaName = TextEditingController(text: 'Pasto ${herd.state.areas.length + 1}');
  late int _color = widget.view?.tracker.colorIndex ?? herd.nextColor();
  late String _area = widget.view?.tracker.areaId ?? (herd.state.areas.isNotEmpty ? herd.state.areas.first.id : (widget.position != null ? _newArea : _noArea));
  late String? _team = widget.view?.tracker.teamId;
  double _radius = 500;
  bool _saving = false;
  String? _error;

  String get _id => widget.view?.id ?? widget.info!.id;
  bool get _editing => widget.view != null;

  @override
  void dispose() {
    _name.dispose();
    _areaName.dispose();
    super.dispose();
  }

  Future<void> _save() async {
    final name = _name.text.trim();
    if (name.length < 2) {
      setState(() => _error = 'Dê um nome ao animal');
      return;
    }
    setState(() {
      _saving = true;
      _error = null;
    });
    Area? newArea;
    if (_area == _newArea && widget.position != null) {
      newArea = Area(
        id: 'a${DateTime.now().millisecondsSinceEpoch.toRadixString(36)}${Random().nextInt(999)}',
        name: _areaName.text.trim().isEmpty ? 'Pasto' : _areaName.text.trim(),
        center: widget.position!,
        radiusMeters: _radius,
      );
    }
    final areaId = _area == _newArea || _area == _noArea ? null : _area;
    if (_editing) {
      if (newArea != null) await herd.saveArea(newArea);
      final t = widget.view!.tracker;
      await herd.updateTracker(t.copyWith(
        name: name,
        colorIndex: _color,
        areaId: newArea?.id ?? areaId,
        clearArea: newArea == null && areaId == null,
        teamId: _team,
        clearTeam: _team == null,
      ));
    } else {
      await herd.addTracker(id: _id, name: name, colorIndex: _color, area: newArea, areaId: areaId, teamId: _team);
    }
    if (mounted) Navigator.of(context).pop();
  }

  @override
  Widget build(BuildContext context) {
    final areas = herd.state.areas;
    final teams = herd.state.teams;
    final manager = !GetIt.instance<SettingsStore>().state.isEmployee;
    final info = widget.info ?? widget.view?.live.info;
    return SafeArea(
      child: SingleChildScrollView(
        padding: const EdgeInsets.fromLTRB(BoviSpace.xl, BoviSpace.md, BoviSpace.xl, BoviSpace.xl),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          mainAxisSize: MainAxisSize.min,
          children: [
            Center(
              child: Container(
                width: 44,
                height: 5,
                decoration: BoxDecoration(color: BoviColors.glassBorder, borderRadius: BorderRadius.circular(8)),
              ),
            ),
            const SizedBox(height: BoviSpace.lg),
            Text(_editing ? 'Editar animal' : 'Adicionar ao rebanho', style: Theme.of(context).textTheme.titleLarge),
            Text(
              'Placa ${shortDeviceId(_id)}${info?.model.isNotEmpty == true ? ' · ${info!.model}' : ''}',
              style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12),
            ),
            const SizedBox(height: BoviSpace.lg),
            BoviTextField(controller: _name, label: 'Nome do animal', icon: Icons.pets_rounded, errorText: _error),
            const SizedBox(height: BoviSpace.lg),
            const Text('Cor', style: TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
            const SizedBox(height: BoviSpace.sm),
            Wrap(spacing: 10, children: [
              for (var i = 0; i < BoviColors.herd.length; i++)
                GestureDetector(
                  onTap: () => setState(() => _color = i),
                  child: AnimatedContainer(
                    duration: BoviMotion.fast,
                    width: 30,
                    height: 30,
                    decoration: BoxDecoration(
                      shape: BoxShape.circle,
                      color: BoviColors.herd[i],
                      border: Border.all(color: _color == i ? BoviColors.textPrimary : Colors.transparent, width: 3),
                    ),
                  ),
                ),
            ]),
            const SizedBox(height: BoviSpace.lg),
            DropdownButtonFormField<String>(
              initialValue: _area,
              decoration: const InputDecoration(labelText: 'Área (pasto)', prefixIcon: Icon(Icons.crop_free_rounded)),
              items: [
                for (final a in areas) DropdownMenuItem(value: a.id, child: Text('${a.name} · raio ${a.radiusMeters.round()} m')),
                if (widget.position != null) const DropdownMenuItem(value: _newArea, child: Text('Nova área aqui (posição atual)')),
                const DropdownMenuItem(value: _noArea, child: Text('Sem área (sem alerta de saída)')),
              ],
              onChanged: (v) => setState(() => _area = v ?? _noArea),
            ),
            if (_area == _newArea) ...[
              const SizedBox(height: BoviSpace.md),
              BoviTextField(controller: _areaName, label: 'Nome da nova área', icon: Icons.edit_location_alt_rounded),
              Row(children: [
                const Text('Raio', style: TextStyle(color: BoviColors.textSecondary)),
                Expanded(
                  child: Slider(
                    value: _radius,
                    min: 50,
                    max: 5000,
                    divisions: 99,
                    label: '${_radius.round()} m',
                    onChanged: (v) => setState(() => _radius = v),
                  ),
                ),
                SizedBox(width: 64, child: Text('${_radius.round()} m', textAlign: TextAlign.end)),
              ]),
            ],
            if (manager && teams.isNotEmpty) ...[
              const SizedBox(height: BoviSpace.md),
              DropdownButtonFormField<String?>(
                initialValue: _team,
                decoration: const InputDecoration(labelText: 'Equipe responsável', prefixIcon: Icon(Icons.groups_rounded)),
                items: [
                  for (final t in teams) DropdownMenuItem(value: t.id, child: Text('${t.name}${t.responsible.isEmpty ? '' : ' · ${t.responsible}'}')),
                  const DropdownMenuItem(value: null, child: Text('Sem equipe')),
                ],
                onChanged: (v) => setState(() => _team = v),
              ),
            ],
            const SizedBox(height: BoviSpace.xl),
            BoviButton(label: _editing ? 'SALVAR' : 'ADICIONAR', icon: Icons.check_rounded, loading: _saving, onPressed: _save),
          ],
        ),
      ),
    );
  }
}
