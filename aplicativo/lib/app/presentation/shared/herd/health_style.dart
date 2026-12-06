import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:flutter/material.dart';

/// Color, label and icon of each animal situation.
extension HealthStyle on TrackerHealth {
  Color get color => switch (this) {
        TrackerHealth.online => BoviColors.success,
        TrackerHealth.outside => BoviColors.danger,
        TrackerHealth.silent => BoviColors.textMuted,
        TrackerHealth.waiting => BoviColors.warning,
      };

  String get label => switch (this) {
        TrackerHealth.online => 'Na área',
        TrackerHealth.outside => 'Fora da área',
        TrackerHealth.silent => 'Sem sinal',
        TrackerHealth.waiting => 'Aguardando posição',
      };

  IconData get icon => switch (this) {
        TrackerHealth.online => Icons.check_circle_rounded,
        TrackerHealth.outside => Icons.warning_rounded,
        TrackerHealth.silent => Icons.signal_cellular_off_rounded,
        TrackerHealth.waiting => Icons.hourglass_top_rounded,
      };
}

/// Label of one animal: like its health, but an online animal without an area
/// (or without a position yet) is not "na área".
extension TrackerStatusLabel on TrackerView {
  String get statusLabel {
    if (health != TrackerHealth.online) return health.label;
    if (live.position == null) return 'Conectada';
    if (area == null) return 'Sem área';
    return health.label;
  }
}

/// "agora", "há 40 s", "há 3 min", "há 2 h".
String timeAgo(DateTime? at, {DateTime? now}) {
  if (at == null) return 'sem posição ainda';
  final d = (now ?? DateTime.now()).difference(at);
  if (d.inSeconds < 10) return 'agora';
  if (d.inSeconds < 60) return 'há ${d.inSeconds} s';
  if (d.inMinutes < 60) return 'há ${d.inMinutes} min';
  if (d.inHours < 24) return 'há ${d.inHours} h';
  return 'há ${d.inDays} d';
}

/// Long host names shortened for small screens: "231ccd91…s2.eu.hivemq.cloud".
String shortHost(String host) => host.length <= 28 ? host : '${host.substring(0, 8)}…${host.substring(host.length - 18)}';

String meters(double m) => m >= 1000 ? '${(m / 1000).toStringAsFixed(1)} km' : '${m.toStringAsFixed(0)} m';
