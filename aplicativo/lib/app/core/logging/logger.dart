// ignore_for_file: avoid_print

/// Logging contract shared by every layer.
abstract interface class Logger {
  void info(String message);
  void warn(String message);
  void error(String message, [Object? error, StackTrace? stackTrace]);
}

/// Default implementation: prints to the console with a timestamp.
class ConsoleLogger implements Logger {
  const ConsoleLogger({this.tag = 'BoviTrace'});

  final String tag;

  @override
  void info(String message) => _print('INFO', message);

  @override
  void warn(String message) => _print('WARN', message);

  @override
  void error(String message, [Object? error, StackTrace? stackTrace]) {
    _print('ERROR', error == null ? message : '$message: $error');
    if (stackTrace != null) _print('ERROR', stackTrace.toString());
  }

  void _print(String level, String message) => print('[${DateTime.now().toIso8601String()}] [$tag] [$level] $message');
}

/// Discards everything (useful in tests).
class SilentLogger implements Logger {
  const SilentLogger();

  @override
  void info(String message) {}

  @override
  void warn(String message) {}

  @override
  void error(String message, [Object? error, StackTrace? stackTrace]) {}
}
