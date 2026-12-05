import 'dart:async';

import 'package:bovitrace_core/bovitrace_core.dart';
import 'package:bovitrace_ui/bovitrace_ui.dart';
import 'package:flutter/material.dart';
import 'package:flutter/services.dart';

/// Banner animado com o último evento do rastreador (some sozinho em 8 s).
class AlertBanner extends StatefulWidget {
  const AlertBanner({super.key, required this.event, required this.id, required this.onDismiss});

  final TrackerEvent? event;

  /// Muda a cada novo evento (reinicia a animação e o tempo).
  final int id;
  final VoidCallback onDismiss;

  @override
  State<AlertBanner> createState() => _AlertBannerState();
}

class _AlertBannerState extends State<AlertBanner> {
  Timer? _timer;

  @override
  void didUpdateWidget(covariant AlertBanner oldWidget) {
    super.didUpdateWidget(oldWidget);
    if (widget.id != oldWidget.id && widget.event != null) {
      HapticFeedback.heavyImpact();
      _timer?.cancel();
      _timer = Timer(const Duration(seconds: 8), widget.onDismiss);
    }
  }

  @override
  void dispose() {
    _timer?.cancel();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final event = widget.event;
    return AnimatedSwitcher(
      duration: BoviMotion.medium,
      switchInCurve: BoviMotion.emphasized,
      transitionBuilder: (child, a) => FadeTransition(
        opacity: a,
        child: SlideTransition(position: Tween(begin: const Offset(0, -0.5), end: Offset.zero).animate(a), child: child),
      ),
      child: event == null ? const SizedBox.shrink() : _content(event),
    );
  }

  Widget _content(TrackerEvent event) {
    final (String title, String body, bool danger) = switch (event) {
      LeftGeofence() => (
          'Saiu da área!',
          '${_meters(event.distanceMeters)} do centro · raio ${_meters(event.radiusMeters)}',
          true,
        ),
      TrackerOffline() => ('Sem sinal do rastreador', 'Nenhuma posição há ${event.silence.inSeconds} s', true),
      ReturnedToGeofence() => ('De volta à área', 'O animal retornou para dentro da cerca', false),
    };
    final color = danger ? BoviColors.danger : BoviColors.success;

    final card = Dismissible(
      key: ValueKey(widget.id),
      direction: DismissDirection.up,
      onDismissed: (_) => widget.onDismiss(),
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
            IconButton(
              onPressed: widget.onDismiss,
              icon: const Icon(Icons.close_rounded, color: BoviColors.textSecondary),
            ),
          ],
        ),
      ),
    );

    return KeyedSubtree(
      key: ValueKey(widget.id),
      child: danger ? card.animate().shake(hz: 4, offset: const Offset(6, 0), duration: 500.ms, delay: 200.ms) : card,
    );
  }

  static String _meters(double m) => m >= 1000 ? '${(m / 1000).toStringAsFixed(2)} km' : '${m.toStringAsFixed(0)} m';
}
