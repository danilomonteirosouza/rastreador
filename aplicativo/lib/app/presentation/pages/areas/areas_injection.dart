import 'package:app/app/presentation/pages/areas/areas_controller.dart';
import 'package:get_it/get_it.dart';

/// Dependencies owned by this screen.
void registerAreasDependencies(GetIt di) => di.registerFactory(() => AreasController(herd: di()));
