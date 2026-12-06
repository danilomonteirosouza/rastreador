import 'package:flutter/material.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';

/// Status label with a pulsing dot (e.g. ONLINE / OFFLINE).
class StatusPill extends StatefulWidget {
  const StatusPill({super.key, required this.label, required this.color, this.pulsing = true});

  final String label;
  final Color color;
  final bool pulsing;

  @override
  State<StatusPill> createState() => _StatusPillState();
}

class _StatusPillState extends State<StatusPill> with SingleTickerProviderStateMixin {
  late final AnimationController _c = AnimationController(vsync: this, duration: const Duration(milliseconds: 1400));

  @override
  void initState() {
    super.initState();
    _sync();
  }

  @override
  void didUpdateWidget(covariant StatusPill oldWidget) {
    super.didUpdateWidget(oldWidget);
    _sync();
  }

  void _sync() {
    if (widget.pulsing && !_c.isAnimating) _c.repeat();
    if (!widget.pulsing) _c.stop();
  }

  @override
  void dispose() {
    _c.dispose();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    return AnimatedContainer(
      duration: BoviMotion.medium,
      padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 6),
      decoration: BoxDecoration(
        color: widget.color.withValues(alpha: 0.14),
        borderRadius: BorderRadius.circular(100),
        border: Border.all(color: widget.color.withValues(alpha: 0.35)),
      ),
      child: Row(
        mainAxisSize: MainAxisSize.min,
        children: [
          SizedBox(
            width: 12,
            height: 12,
            child: AnimatedBuilder(
              animation: _c,
              builder: (_, __) => Stack(
                alignment: Alignment.center,
                children: [
                  if (widget.pulsing)
                    Transform.scale(
                      scale: 1 + _c.value * 1.4,
                      child: Container(
                        width: 7,
                        height: 7,
                        decoration: BoxDecoration(
                          shape: BoxShape.circle,
                          color: widget.color.withValues(alpha: (1 - _c.value) * 0.6),
                        ),
                      ),
                    ),
                  Container(width: 7, height: 7, decoration: BoxDecoration(shape: BoxShape.circle, color: widget.color)),
                ],
              ),
            ),
          ),
          const SizedBox(width: 6),
          AnimatedSwitcher(
            duration: BoviMotion.medium,
            child: Text(
              widget.label,
              key: ValueKey(widget.label),
              style: TextStyle(color: widget.color, fontSize: 11, fontWeight: FontWeight.w800, letterSpacing: 1.2),
            ),
          ),
        ],
      ),
    );
  }
}
