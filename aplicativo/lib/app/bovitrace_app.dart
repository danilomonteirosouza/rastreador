import 'package:app/app/presentation/di/injection.dart';
import 'package:app/app/presentation/navigation/app_router.dart';
import 'package:app/app/presentation/shared/theme/app_theme.dart';
import 'package:flutter/material.dart';

/// Root widget: theme and router.
class BoviTraceApp extends StatelessWidget {
  const BoviTraceApp({super.key});

  @override
  Widget build(BuildContext context) => MaterialApp.router(
        title: 'BoviTrace',
        debugShowCheckedModeBanner: false,
        theme: buildBoviTheme(),
        routerConfig: getIt<AppRouter>().router,
      );
}
