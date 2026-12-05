/// Contrato de log usado por todos os módulos (Dependency Inversion).
abstract interface class Logger {
  void info(String message);
  void warn(String message);
  void error(String message, [Object? error, StackTrace? stackTrace]);
}

/// Implementação padrão: escreve no console com carimbo de data/hora.
class ConsoleLogger implements Logger {
  const ConsoleLogger({this.tag = 'BoviTrace'});

  final String tag;

  String get _now => DateTime.now().toIso8601String();

  @override
  void info(String message) => _print('INFO', message);

  @override
  void warn(String message) => _print('WARN', message);

  @override
  void error(String message, [Object? error, StackTrace? stackTrace]) {
    _print('ERRO', error == null ? message : '$message: $error');
    if (stackTrace != null) _print('ERRO', stackTrace.toString());
  }

  // ignore: avoid_print
  void _print(String level, String message) => print('[$_now] [$tag] [$level] $message');
}

/// Logger que descarta tudo (útil em testes).
class SilentLogger implements Logger {
  const SilentLogger();

  @override
  void info(String message) {}

  @override
  void warn(String message) {}

  @override
  void error(String message, [Object? error, StackTrace? stackTrace]) {}
}
