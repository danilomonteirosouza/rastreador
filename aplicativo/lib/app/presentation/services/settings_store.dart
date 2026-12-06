import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/usecases/settings/load_settings.dart';
import 'package:app/app/domain/usecases/settings/save_settings.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// App-wide settings currently in effect.
class SettingsStore extends Cubit<AppSettings> {
  SettingsStore({required AppSettings initial, required LoadSettings loadSettings, required SaveSettings saveSettings})
      : _load = loadSettings,
        _save = saveSettings,
        super(initial);

  final LoadSettings _load;
  final SaveSettings _save;

  Future<void> load() async => emit(await _load());

  /// Saves [settings] and makes them effective.
  Future<AppSettings> apply(AppSettings settings) async {
    await _save(settings);
    emit(settings);
    return settings;
  }

  Future<void> update(AppSettings Function(AppSettings current) change) => apply(change(state));
}
