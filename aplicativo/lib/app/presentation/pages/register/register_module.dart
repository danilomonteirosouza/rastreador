import 'package:app/app/core/modules/page_module.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/register/register_controller.dart';
import 'package:app/app/presentation/pages/register/register_injection.dart';
import 'package:app/app/presentation/pages/register/register_page.dart';
import 'package:app/app/presentation/shared/animations/transitions.dart';
import 'package:flutter_bloc/flutter_bloc.dart';
import 'package:get_it/get_it.dart';
import 'package:go_router/go_router.dart';

class RegisterModule extends PageModule {
  const RegisterModule();

  @override
  String get name => Routes.register;

  @override
  void register(GetIt di) => registerRegisterDependencies(di);

  @override
  List<RouteBase> get routes => [
        GoRoute(
          name: Routes.register,
          path: Routes.path(Routes.register),
          pageBuilder: (context, state) => BoviTransitions.sharedAxisHorizontal(
            state,
            BlocProvider(create: (_) => GetIt.instance<RegisterController>(), child: const RegisterPage()),
          ),
        ),
      ];
}
