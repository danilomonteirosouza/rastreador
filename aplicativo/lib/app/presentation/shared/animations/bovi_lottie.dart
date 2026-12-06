import 'package:flutter/widgets.dart';
import 'package:lottie/lottie.dart';

/// Original BoviTrace Lottie animations (`assets/lottie/`).
enum BoviAnimation {
  /// Concentric waves: connection, signal search.
  radar('radar.json'),

  /// Location pin dropping and floating: app brand. Use `loopFrom: 0.51`
  /// to repeat only the floating part after the drop.
  pin('pin.json'),

  /// Circle + check mark: operation completed.
  success('success.json'),

  /// Pulsing ring with an exclamation mark: alert.
  alert('alert.json');

  const BoviAnimation(this.file);

  final String file;

  String get assetPath => 'assets/lottie/$file';
}

/// Plays a [BoviAnimation].
///
/// * [color] tints every drawn pixel (keeps transparency);
/// * [loopFrom] (0–1): plays once, then loops from that point;
/// * [onCompleted]: called at the end of the first run.
class BoviLottie extends StatefulWidget {
  const BoviLottie(
    this.animation, {
    super.key,
    this.size = 160,
    this.repeat = true,
    this.color,
    this.loopFrom,
    this.onCompleted,
  });

  final BoviAnimation animation;
  final double size;
  final bool repeat;
  final Color? color;
  final double? loopFrom;
  final VoidCallback? onCompleted;

  @override
  State<BoviLottie> createState() => _BoviLottieState();
}

class _BoviLottieState extends State<BoviLottie> with SingleTickerProviderStateMixin {
  late final AnimationController _controller = AnimationController(vsync: this);

  @override
  void dispose() {
    _controller.dispose();
    super.dispose();
  }

  void _onLoaded(LottieComposition composition) {
    _controller.duration = composition.duration;
    _controller.forward(from: 0).whenComplete(() {
      if (!mounted) return;
      widget.onCompleted?.call();
      if (widget.loopFrom != null) {
        _controller.repeat(min: widget.loopFrom!, max: 1);
      } else if (widget.repeat) {
        _controller.repeat();
      }
    });
  }

  @override
  Widget build(BuildContext context) {
    final lottie = Lottie.asset(
      widget.animation.assetPath,
      controller: _controller,
      width: widget.size,
      height: widget.size,
      fit: BoxFit.contain,
      onLoaded: _onLoaded,
    );
    final color = widget.color;
    return color == null ? lottie : ColorFiltered(colorFilter: ColorFilter.mode(color, BlendMode.srcIn), child: lottie);
  }
}
