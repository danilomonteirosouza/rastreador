import 'package:app/app/core/modules/page_module.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/areas/areas_controller.dart';
import 'package:app/app/presentation/pages/areas/areas_injection.dart';
import 'package:app/app/presentation/pages/areas/areas_page.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/services/telemetry_session.dart';
import 'package:app/app/presentation/shared/animations/transitions.dart';
import 'package:flutter_bloc/flutter_bloc.dart';
import 'package:get_it/get_it.dart';
import 'package:go_router/go_router.dart';

class AreasModule extends PageModule {
  const AreasModule();

  @override
  String get name => Routes.areas;

  @override
  void register(GetIt di) => registerAreasDependencies(di);

  @override
  List<RouteBase> get routes => [
        GoRoute(
          name: Routes.areas,
          path: Routes.path(Routes.areas),
          pageBuilder: (context, state) {
            final di = GetIt.instance;
            return BoviTransitions.sharedAxisHorizontal(
              state,
              MultiBlocProvider(
                providers: [
                  BlocProvider(create: (_) => di<AreasController>()),
                  BlocProvider.value(value: di<HerdSession>()),
                  BlocProvider.value(value: di<SettingsStore>()),
                  BlocProvider.value(value: di<TelemetrySession>()),
                ],
                child: const AreasPage(),
              ),
            );
          },
        ),
      ];
}
