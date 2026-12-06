import 'dart:math' as math;
import 'dart:ui';

import 'package:flutter/material.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';

/// "Aurora" background: blurred light blobs drifting slowly.
class AuroraBackground extends StatefulWidget {
  const AuroraBackground({super.key, required this.child, this.intensity = 1});

  final Widget child;

  /// 0 (no glow) to 1 (full glow).
  final double intensity;

  @override
  State<AuroraBackground> createState() => _AuroraBackgroundState();
}

class _AuroraBackgroundState extends State<AuroraBackground> with SingleTickerProviderStateMixin {
  late final AnimationController _controller =
      AnimationController(vsync: this, duration: const Duration(seconds: 18))..repeat();

  @override
  void dispose() {
    _controller.dispose();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    return Stack(
      fit: StackFit.expand,
      children: [
        const ColoredBox(color: BoviColors.background),
        RepaintBoundary(
          child: AnimatedBuilder(
            animation: _controller,
            builder: (context, _) {
              final t = _controller.value * 2 * math.pi;
              final size = MediaQuery.sizeOf(context);
              return Stack(
                children: [
                  _blob(size, BoviColors.mint, 0.22, Offset(0.15 + 0.10 * math.sin(t), 0.12 + 0.06 * math.cos(t))),
                  _blob(size, BoviColors.violet, 0.26,
                      Offset(0.85 + 0.08 * math.cos(t * 0.8), 0.30 + 0.10 * math.sin(t * 0.8))),
                  _blob(size, BoviColors.mint, 0.14,
                      Offset(0.40 + 0.12 * math.sin(t * 0.6 + 1), 0.92 + 0.05 * math.cos(t * 0.6))),
                ],
              );
            },
          ),
        ),
        BackdropFilter(filter: ImageFilter.blur(sigmaX: 60, sigmaY: 60), child: const SizedBox.expand()),
        widget.child,
      ],
    );
  }

  Widget _blob(Size screen, Color color, double alpha, Offset anchor) {
    final d = screen.width * 0.9;
    return Positioned(
      left: screen.width * anchor.dx - d / 2,
      top: screen.height * anchor.dy - d / 2,
      child: Container(
        width: d,
        height: d,
        decoration: BoxDecoration(
          shape: BoxShape.circle,
          gradient: RadialGradient(
            colors: [color.withValues(alpha: alpha * widget.intensity), color.withValues(alpha: 0)],
          ),
        ),
      ),
    );
  }
}
