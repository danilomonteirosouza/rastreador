import 'package:app/app/presentation/pages/herd/herd_controller.dart';
import 'package:get_it/get_it.dart';

/// Dependencies owned by this screen.
void registerHerdDependencies(GetIt di) => di.registerFactory(() => HerdController(herd: di()));
