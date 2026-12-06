import 'package:app/app/presentation/pages/commands/commands_controller.dart';
import 'package:get_it/get_it.dart';

/// Dependencies owned by this screen.
void registerCommandsDependencies(GetIt di) => di.registerFactory(() => CommandsController(herd: di()));
