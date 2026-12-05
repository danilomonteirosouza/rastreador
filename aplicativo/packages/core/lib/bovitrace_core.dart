/// Núcleo compartilhado (shared kernel) do BoviTrace.
///
/// Contém apenas tipos e contratos usados por mais de um módulo. Nenhum
/// módulo de funcionalidade depende de outro: todos dependem só deste núcleo.
library;

export 'src/clock.dart';
export 'src/geo_math.dart';
export 'src/geo_point.dart';
export 'src/logger.dart';
export 'src/result.dart';
export 'src/tracker_event.dart';
