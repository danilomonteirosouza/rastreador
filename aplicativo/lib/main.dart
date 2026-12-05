import 'package:flutter/widgets.dart';

import 'app/app.dart';
import 'app/dependencies.dart';

/// Ponto de entrada: monta as dependências e inicia o shell do aplicativo.
Future<void> main() async {
  WidgetsFlutterBinding.ensureInitialized();
  final dependencies = await AppDependencies.create();
  runApp(BoviTraceApp(dependencies: dependencies));
}
