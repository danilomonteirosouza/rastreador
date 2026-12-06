import 'package:app/app/core/modules/page_module.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/login/login_controller.dart';
import 'package:app/app/presentation/pages/login/login_injection.dart';
import 'package:app/app/presentation/pages/login/login_page.dart';
import 'package:app/app/presentation/shared/animations/transitions.dart';
import 'package:flutter_bloc/flutter_bloc.dart';
import 'package:get_it/get_it.dart';
import 'package:go_router/go_router.dart';

class LoginModule extends PageModule {
  const LoginModule();

  @override
  String get name => Routes.login;

  @override
  void register(GetIt di) => registerLoginDependencies(di);

  @override
  List<RouteBase> get routes => [
        GoRoute(
          name: Routes.login,
          path: Routes.path(Routes.login),
          pageBuilder: (context, state) => BoviTransitions.fadeThrough(
            state,
            BlocProvider(create: (_) => GetIt.instance<LoginController>(), child: const LoginPage()),
          ),
        ),
      ];
}
