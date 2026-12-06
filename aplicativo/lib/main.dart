import 'package:app/app/bovitrace_app.dart';
import 'package:app/app/presentation/di/injection.dart';
import 'package:flutter/widgets.dart';

/// Entry point: builds the dependency graph and starts the app.
Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  await configureDependencies();
  runApp(const BoviTraceApp());
}
