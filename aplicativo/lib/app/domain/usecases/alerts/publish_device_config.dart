import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/device_config.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';

/// Publishes the device alert config, retained, on `<baseTopic>/config`.
class PublishDeviceConfig {
  const PublishDeviceConfig(this._repository);

  final TelemetryRepository _repository;

  static String topicFor(String baseTopic) => '$baseTopic/config';

  Future<Result<void>> call(String baseTopic, DeviceConfig config) =>
      _repository.publish(topicFor(baseTopic), config.toJson(), retain: true);
}
