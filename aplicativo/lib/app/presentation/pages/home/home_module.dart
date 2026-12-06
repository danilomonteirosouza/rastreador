import 'package:app/app/core/modules/page_module.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/home/home_controller.dart';
import 'package:app/app/presentation/pages/home/home_injection.dart';
import 'package:app/app/presentation/pages/home/home_page.dart';
import 'package:app/app/presentation/services/auth_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:app/app/presentation/services/tracker_monitor.dart';
import 'package:app/app/presentation/shared/animations/transitions.dart';
import 'package:flutter_bloc/flutter_bloc.dart';
import 'package:get_it/get_it.dart';
import 'package:go_router/go_router.dart';

class HomeModule extends PageModule {
  const HomeModule();

  @override
  String get name => Routes.home;

  @override
  void register(GetIt di) => registerHomeDependencies(di);

  @override
  List<RouteBase> get routes => [
        GoRoute(
          name: Routes.home,
          path: Routes.path(Routes.home),
          pageBuilder: (context, state) {
            final di = GetIt.instance;
            return BoviTransitions.fadeThrough(
              state,
              MultiBlocProvider(
                providers: [
                  BlocProvider(create: (_) => di<HomeController>()),
                  BlocProvider.value(value: di<TelemetrySession>()),
                  BlocProvider.value(value: di<TrackerMonitor>()),
                  BlocProvider.value(value: di<SettingsStore>()),
                  BlocProvider.value(value: di<AuthSession>()),
                ],
                child: const HomePage(),
              ),
            );
          },
        ),
      ];
}
