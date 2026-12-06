import 'package:app/app/presentation/pages/home/home_controller.dart';
import 'package:get_it/get_it.dart';

/// Dependencies owned by the home screen.
void registerHomeDependencies(GetIt di) =>
    di.registerFactory(() => HomeController(monitor: di(), alerts: di(), telemetry: di()));
