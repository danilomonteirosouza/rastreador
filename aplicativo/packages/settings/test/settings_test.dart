import 'package:bovitrace_settings/bovitrace_settings.dart';
import 'package:flutter_test/flutter_test.dart';

class _MemoryRepository implements SettingsRepository {
  _MemoryRepository(this.stored);

  AppSettings stored;
  int saves = 0;

  @override
  Future<AppSettings> load() async => stored;

  @override
  Future<void> save(AppSettings settings) async {
    stored = settings;
    saves++;
  }
}

void main() {
  const defaults = AppSettings(
    brokerHost: 'broker',
    username: 'rastreador',
    password: 'segredo',
    topic: 'rastreador',
    radiusMeters: 500,
    alertPhone: '',
    mapProviderId: 'osm',
  );

  test('carrega, aplica e salva', () async {
    final repo = _MemoryRepository(defaults.copyWith(radiusMeters: 300));
    final cubit = SettingsCubit(repository: repo, initial: defaults);
    await cubit.load();
    expect(cubit.state.loaded, isTrue);
    expect(cubit.state.settings.radiusMeters, 300);

    await cubit.apply(cubit.state.settings.copyWith(alertPhone: '5581999990000'));
    expect(repo.stored.alertPhone, '5581999990000');
    expect(cubit.state.settings.alertPhone, '5581999990000');
    await cubit.close();
  });

  test('trocar o mapa salva na hora', () async {
    final repo = _MemoryRepository(defaults);
    final cubit = SettingsCubit(repository: repo, initial: defaults);
    await cubit.selectMapProvider('maptiler');
    expect(repo.stored.mapProviderId, 'maptiler');
    expect(repo.saves, 1);
    await cubit.close();
  });

  test('toString não expõe a senha', () {
    expect(defaults.toString(), isNot(contains('segredo')));
  });
}
