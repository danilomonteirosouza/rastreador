import 'package:app/app/presentation/pages/home/home_controller.dart';
import 'package:get_it/get_it.dart';

/// Dependencies owned by the map screen.
void registerHomeDependencies(GetIt di) =>
    di.registerFactory(() => HomeController(herd: di(), alerts: di(), telemetry: di()));
