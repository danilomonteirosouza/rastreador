import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/device_config.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';

/// Publishes the alert config of one board, retained, on `<root>/<id>/config`.
class PublishDeviceConfig {
  const PublishDeviceConfig(this._repository);

  final TelemetryRepository _repository;

  static String topicFor(String root, String deviceId) => '$root/$deviceId/config';

  Future<Result<void>> call(String root, String deviceId, DeviceConfig config) =>
      _repository.publish(topicFor(root, deviceId), config.toJson(), retain: true);

  /// Removes the retained config (animal removed from the app).
  Future<Result<void>> clear(String root, String deviceId) =>
      _repository.publish(topicFor(root, deviceId), '', retain: true);
}
