import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/repositories/alert_service.dart';
import 'package:app/app/domain/services/alert_service_registry.dart';

/// Finds the chat id for services that support it (e.g. Telegram).
class DiscoverAlertChat {
  const DiscoverAlertChat(this._registry);

  final AlertServiceRegistry _registry;

  bool supports(String serviceId) => _registry.resolve(serviceId) is AlertRecipientDiscovery;

  Future<Result<String>> call(String serviceId) async {
    final service = _registry.resolve(serviceId);
    if (service is AlertRecipientDiscovery) return (service as AlertRecipientDiscovery).discoverChatId();
    return const Failure('Este serviço não identifica o chat automaticamente');
  }
}
