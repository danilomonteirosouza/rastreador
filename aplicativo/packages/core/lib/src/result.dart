/// Resultado de uma operação que pode falhar, sem uso de exceções no domínio.
sealed class Result<T> {
  const Result();

  bool get isSuccess => this is Success<T>;
}

final class Success<T> extends Result<T> {
  const Success(this.value);

  final T value;
}

final class Failure<T> extends Result<T> {
  const Failure(this.message, [this.cause]);

  final String message;
  final Object? cause;
}
