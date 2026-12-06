import 'package:app/app/presentation/pages/login/login_controller.dart';
import 'package:get_it/get_it.dart';

/// Dependencies owned by the login screen.
void registerLoginDependencies(GetIt di) => di.registerFactory(() => LoginController(authSession: di()));
