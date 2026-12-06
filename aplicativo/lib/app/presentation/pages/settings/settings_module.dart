import 'package:app/app/core/modules/page_module.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/settings/settings_controller.dart';
import 'package:app/app/presentation/pages/settings/settings_injection.dart';
import 'package:app/app/presentation/pages/settings/settings_page.dart';
import 'package:app/app/presentation/services/auth_session.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/animations/transitions.dart';
import 'package:flutter_bloc/flutter_bloc.dart';
import 'package:get_it/get_it.dart';
import 'package:go_router/go_router.dart';

class SettingsModule extends PageModule {
  const SettingsModule();

  @override
  String get name => Routes.settings;

  @override
  void register(GetIt di) => registerSettingsDependencies(di);

  @override
  List<RouteBase> get routes => [
        GoRoute(
          name: Routes.settings,
          path: Routes.path(Routes.settings),
          pageBuilder: (context, state) {
            final di = GetIt.instance;
            return BoviTransitions.sharedAxisVertical(
              state,
              MultiBlocProvider(
                providers: [
                  BlocProvider(create: (_) => di<SettingsController>()),
                  BlocProvider.value(value: di<SettingsStore>()),
                  BlocProvider.value(value: di<HerdSession>()),
                  BlocProvider.value(value: di<AuthSession>()),
                ],
                child: const SettingsPage(),
              ),
            );
          },
        ),
      ];
}
