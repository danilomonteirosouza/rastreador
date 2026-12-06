import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';

/// Sends a command to ONE board (`<root>/<id>/cmd`): ligarLed, statusRede, testeSms...
class SendDeviceCommand {
  const SendDeviceCommand(this._repository);
  final TelemetryRepository _repository;
  Future<Result<void>> call({required String root, required String deviceId, required String command}) =>
      _repository.publish('$root/$deviceId/cmd', command);
}
