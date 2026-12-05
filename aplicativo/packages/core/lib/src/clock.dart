/// Fonte de tempo injetável (permite testar regras dependentes de tempo).
abstract interface class Clock {
  DateTime now();
}

class SystemClock implements Clock {
  const SystemClock();

  @override
  DateTime now() => DateTime.now();
}
