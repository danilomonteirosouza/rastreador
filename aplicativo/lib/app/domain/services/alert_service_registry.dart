import 'package:app/app/domain/repositories/alert_service.dart';

/// Available alert services and the choice by id.
class AlertServiceRegistry {
  AlertServiceRegistry({required List<AlertService> services, required this.defaultId})
      : services = List.unmodifiable(services) {
    if (!services.any((s) => s.id == defaultId)) {
      throw ArgumentError.value(defaultId, 'defaultId', 'not in the list of services');
    }
  }

  final List<AlertService> services;
  final String defaultId;

  AlertService get defaultService => services.firstWhere((s) => s.id == defaultId);

  /// The service with [id] when it exists and is available; otherwise the default.
  AlertService resolve(String id) {
    for (final s in services) {
      if (s.id == id && s.isAvailable) return s;
    }
    return defaultService;
  }
}
