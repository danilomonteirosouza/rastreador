/// Outcome of an operation that may fail, without throwing in the domain.
sealed class Result<T> {
  const Result();

  bool get isSuccess => this is Success<T>;
}

final class Success<T> extends Result<T> {
  const Success(this.value);

  final T value;
}

/// [message] is user-facing (Portuguese); [cause] keeps the technical error.
final class Failure<T> extends Result<T> {
  const Failure(this.message, [this.cause]);

  final String message;
  final Object? cause;
}
