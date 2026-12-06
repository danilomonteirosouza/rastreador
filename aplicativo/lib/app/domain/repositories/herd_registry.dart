import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/cloud_registry_config.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/domain/repositories/telemetry_repository.dart';
import 'package:equatable/equatable.dart';

/// A change made on another phone (or on the server).
sealed class RegistryChange extends Equatable {
  const RegistryChange(this.id);
  final String id;
}

final class TrackerChanged extends RegistryChange {
  const TrackerChanged(super.id, this.tracker);

  /// `null` = removed.
  final Tracker? tracker;
  @override
  List<Object?> get props => [id, tracker];
}

final class AreaChanged extends RegistryChange {
  const AreaChanged(super.id, this.area);
  final Area? area;
  @override
  List<Object?> get props => [id, area];
}

final class TeamChanged extends RegistryChange {
  const TeamChanged(super.id, this.team);
  final Team? team;
  @override
  List<Object?> get props => [id, team];
}

/// Profile of a person (`null` = removed).
final class UserChanged extends RegistryChange {
  const UserChanged(super.id, this.user);
  final UserAccess? user;
  @override
  List<Object?> get props => [id, user];
}

/// Supervision phones: receive the SMS of every board, of every team and area.
final class SupervisionChanged extends RegistryChange {
  const SupervisionChanged(this.phones) : super(supervisionId);
  static const supervisionId = 'supervisao';
  final List<String> phones;
  @override
  List<Object?> get props => [id, phones];
}

/// Shared herd register, so every phone sees the same animals, areas, teams,
/// users (profiles) and supervision phones.
///
/// Implementations: the MQTT broker itself (default, retained messages) or a
/// cloud server (REST API), chosen in Ajustes → Servidor.
abstract interface class HerdRegistry {
  /// Changes coming from other phones/the server (including the initial load).
  Stream<RegistryChange> get changes;

  /// Starts receiving (e.g. first download from the server).
  Future<void> start();

  Future<Result<void>> putTracker(Tracker tracker);
  Future<Result<void>> removeTracker(String id);
  Future<Result<void>> putArea(Area area);
  Future<Result<void>> removeArea(String id);
  Future<Result<void>> putTeam(Team team);
  Future<Result<void>> removeTeam(String id);
  Future<Result<void>> putUser(UserAccess user);
  Future<Result<void>> removeUser(String id);
  Future<Result<void>> putSupervision(List<String> phones);
}

/// The register kept on an MQTT broker reached through [telemetry] (used to
/// fill a new server before switching to it).
typedef HerdRegistryOnBroker = HerdRegistry Function(TelemetryRepository telemetry, String root);

/// Checks a cloud register configuration before it is used.
abstract interface class CloudRegistryChecker {
  /// Number of records found, or why the service refused.
  Future<Result<int>> test(CloudRegistryConfig config);
}
