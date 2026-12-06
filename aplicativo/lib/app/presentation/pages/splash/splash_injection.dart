import 'package:app/app/presentation/pages/splash/splash_controller.dart';
import 'package:get_it/get_it.dart';

/// Dependencies owned by the splash screen.
void registerSplashDependencies(GetIt di) => di.registerFactory(() => SplashController(authSession: di()));
