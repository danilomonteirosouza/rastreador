import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/cloud_registry_config.dart';
import 'package:app/app/domain/repositories/herd_registry.dart';

/// "Testar": reads the cloud register with a configuration not in use yet.
class TestCloudRegistry {
  const TestCloudRegistry(this._checker);
  final CloudRegistryChecker _checker;
  Future<Result<int>> call(CloudRegistryConfig config) => _checker.test(config);
}
