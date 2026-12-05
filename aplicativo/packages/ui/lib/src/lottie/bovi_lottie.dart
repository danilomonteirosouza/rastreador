import 'package:flutter/widgets.dart';
import 'package:lottie/lottie.dart';

/// Animações Lottie originais do BoviTrace (assets deste pacote).
enum BoviAnimation {
  /// Ondas concêntricas: conexão, busca de sinal.
  radar('radar.json'),

  /// Pino de localização caindo e flutuando: marca do aplicativo.
  /// Use `loopFrom: 0.51` para repetir só a flutuação depois da queda.
  pin('pin.json'),

  /// Círculo + check: operação concluída.
  success('success.json'),

  /// Anel pulsante com exclamação: alerta.
  alert('alert.json');

  const BoviAnimation(this.file);

  final String file;

  String get assetPath => 'packages/bovitrace_ui/assets/lottie/$file';
}

/// Exibe uma [BoviAnimation].
///
/// * [color] recolore traços e preenchimentos;
/// * [loopFrom] (0–1): toca a animação inteira uma vez e depois repete só o
///   trecho a partir desse ponto;
/// * [onCompleted]: chamado ao fim da primeira execução.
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
    final color = widget.color;
    final lottie = Lottie.asset(
      widget.animation.assetPath,
      controller: _controller,
      width: widget.size,
      height: widget.size,
      fit: BoxFit.contain,
      onLoaded: _onLoaded,
    );
    // Recolore só os pixels desenhados (preserva a transparência).
    return color == null ? lottie : ColorFiltered(colorFilter: ColorFilter.mode(color, BlendMode.srcIn), child: lottie);
  }
}
