import 'dart:async';

import 'package:app/app/domain/entities/tracker_event.dart';
import 'package:app/app/presentation/pages/home/home_controller.dart';
import 'package:app/app/presentation/shared/animations/bovi_lottie.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'package:flutter_animate/flutter_animate.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Animated banner with the latest tracker event (auto-dismissed after 8 s).
class AlertBanner extends StatefulWidget {
  const AlertBanner({super.key});

  @override
  State<AlertBanner> createState() => _AlertBannerState();
}

class _AlertBannerState extends State<AlertBanner> {
  Timer? _timer;

  @override
  void dispose() {
    _timer?.cancel();
    super.dispose();
  }

  static String _meters(double m) => m >= 1000 ? '${(m / 1000).toStringAsFixed(2)} km' : '${m.toStringAsFixed(0)} m';

  @override
  Widget build(BuildContext context) {
    return BlocConsumer<HomeController, HomeState>(
      listenWhen: (a, b) => a.bannerId != b.bannerId && b.banner != null,
      listener: (context, s) {
        HapticFeedback.heavyImpact();
        _timer?.cancel();
        _timer = Timer(const Duration(seconds: 8), context.read<HomeController>().dismissBanner);
      },
      buildWhen: (a, b) => a.banner != b.banner || a.bannerId != b.bannerId,
      builder: (context, s) => AnimatedSwitcher(
        duration: BoviMotion.medium,
        switchInCurve: BoviMotion.emphasized,
        transitionBuilder: (child, a) => FadeTransition(
          opacity: a,
          child: SlideTransition(position: Tween(begin: const Offset(0, -0.5), end: Offset.zero).animate(a), child: child),
        ),
        child: s.banner == null ? const SizedBox.shrink() : _content(context, s.banner!, s.bannerId),
      ),
    );
  }

  Widget _content(BuildContext context, TrackerEvent event, int id) {
    final (String title, String body, bool danger) = switch (event) {
      LeftGeofence() => (
          '${event.displayName} saiu da área!',
          '${event.areaName.isEmpty ? '' : '${event.areaName} · '}${_meters(event.distanceMeters)} do centro · raio ${_meters(event.radiusMeters)}',
          true,
        ),
      TrackerOffline() => (
          '${event.displayName} sem sinal',
          event.silence.inMinutes > 0 ? 'Nenhuma posição há ${event.silence.inMinutes} min' : 'A placa saiu do ar',
          true,
        ),
      ReturnedToGeofence() => ('${event.displayName} voltou', 'De volta à área${event.areaName.isEmpty ? '' : ' ${event.areaName}'}', false),
    };
    final color = danger ? BoviColors.danger : BoviColors.success;
    final dismiss = context.read<HomeController>().dismissBanner;

    final card = Dismissible(
      key: ValueKey(id),
      direction: DismissDirection.up,
      onDismissed: (_) => dismiss(),
      child: GlassCard(
        padding: const EdgeInsets.all(BoviSpace.md),
        tint: color.withValues(alpha: 0.18),
        borderColor: color.withValues(alpha: 0.6),
        child: Row(
          children: [
            danger
                ? const BoviLottie(BoviAnimation.alert, size: 52)
                : const BoviLottie(BoviAnimation.success, size: 52, repeat: false),
            const SizedBox(width: BoviSpace.md),
            Expanded(
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Text(title, style: TextStyle(color: color, fontWeight: FontWeight.w900, fontSize: 16)),
                  Text(body, style: const TextStyle(color: BoviColors.textPrimary, fontSize: 12.5)),
                ],
              ),
            ),
            IconButton(onPressed: dismiss, icon: const Icon(Icons.close_rounded, color: BoviColors.textSecondary)),
          ],
        ),
      ),
    );

    return KeyedSubtree(
      key: ValueKey(id),
      child: danger ? card.animate().shake(hz: 4, offset: const Offset(6, 0), duration: 500.ms, delay: 200.ms) : card,
    );
  }
}
