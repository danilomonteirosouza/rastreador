import 'package:app/app/core/modules/page_module.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/splash/splash_controller.dart';
import 'package:app/app/presentation/pages/splash/splash_injection.dart';
import 'package:app/app/presentation/pages/splash/splash_page.dart';
import 'package:app/app/presentation/shared/animations/transitions.dart';
import 'package:flutter_bloc/flutter_bloc.dart';
import 'package:get_it/get_it.dart';
import 'package:go_router/go_router.dart';

class SplashModule extends PageModule {
  const SplashModule();

  @override
  String get name => Routes.splash;

  @override
  void register(GetIt di) => registerSplashDependencies(di);

  @override
  List<RouteBase> get routes => [
        GoRoute(
          name: Routes.splash,
          path: Routes.path(Routes.splash),
          pageBuilder: (context, state) => BoviTransitions.fadeThrough(
            state,
            BlocProvider(create: (_) => GetIt.instance<SplashController>()..start(), child: const SplashPage()),
          ),
        ),
      ];
}
