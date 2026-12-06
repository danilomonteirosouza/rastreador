import 'package:app/app/presentation/pages/register/register_controller.dart';
import 'package:get_it/get_it.dart';

/// Dependencies owned by the register screen.
void registerRegisterDependencies(GetIt di) => di.registerFactory(() => RegisterController(authSession: di()));
