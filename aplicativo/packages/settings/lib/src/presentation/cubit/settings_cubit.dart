import 'package:equatable/equatable.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

import '../../domain/app_settings.dart';
import '../../domain/settings_repository.dart';

class SettingsState extends Equatable {
  const SettingsState({required this.settings, this.loaded = false});

  /// Configurações em vigor (já aplicadas e salvas).
  final AppSettings settings;
  final bool loaded;

  @override
  List<Object?> get props => [settings, loaded];
}

/// Carrega, aplica e salva as configurações.
class SettingsCubit extends Cubit<SettingsState> {
  SettingsCubit({required SettingsRepository repository, required AppSettings initial})
      : _repository = repository,
        super(SettingsState(settings: initial));

  final SettingsRepository _repository;

  Future<void> load() async {
    final settings = await _repository.load();
    emit(SettingsState(settings: settings, loaded: true));
  }

  /// Aplica e salva [draft]; devolve as configurações em vigor.
  Future<AppSettings> apply(AppSettings draft) async {
    await _repository.save(draft);
    emit(SettingsState(settings: draft, loaded: true));
    return draft;
  }

  /// Troca o serviço de mapa (aplicado na hora, sem reconectar).
  Future<void> selectMapProvider(String id) => apply(state.settings.copyWith(mapProviderId: id));
}
