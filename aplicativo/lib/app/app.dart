import 'package:bovitrace_auth/bovitrace_auth.dart';
import 'package:bovitrace_monitoring/bovitrace_monitoring.dart';
import 'package:bovitrace_settings/bovitrace_settings.dart';
import 'package:bovitrace_telemetry/bovitrace_telemetry.dart';
import 'package:bovitrace_ui/bovitrace_ui.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

import 'dependencies.dart';
import 'splash_page.dart';

/// Shell do aplicativo: fornece o estado de cada microfrontend e o tema.
class BoviTraceApp extends StatelessWidget {
  const BoviTraceApp({super.key, required this.dependencies});

  final AppDependencies dependencies;

  @override
  Widget build(BuildContext context) {
    final initial = dependencies.initialSettings;
    return RepositoryProvider.value(
      value: dependencies,
      child: MultiBlocProvider(
        providers: [
          BlocProvider(create: (_) => AuthCubit(repository: dependencies.authRepository)),
          BlocProvider(
            create: (_) => SettingsCubit(repository: dependencies.settingsRepository, initial: initial)..load(),
          ),
          BlocProvider(create: (_) => TelemetryBloc(repository: dependencies.telemetryRepository)),
          BlocProvider(
            create: (_) => MonitoringBloc(geofenceMonitor: GeofenceMonitor(radiusMeters: initial.radiusMeters)),
          ),
        ],
        child: MaterialApp(
          title: 'BoviTrace',
          debugShowCheckedModeBanner: false,
          theme: buildBoviTheme(),
          home: const SplashPage(),
        ),
      ),
    );
  }
}
