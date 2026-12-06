import 'package:app/app/presentation/pages/teams/teams_controller.dart';
import 'package:get_it/get_it.dart';

/// Dependencies owned by this screen.
void registerTeamsDependencies(GetIt di) => di.registerFactory(() => TeamsController(herd: di()));
