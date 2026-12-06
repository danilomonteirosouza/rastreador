import 'package:app/app/presentation/navigation/app_navigator.dart';
import 'package:app/app/presentation/pages/splash/splash_controller.dart';
import 'package:app/app/presentation/shared/animations/bovi_lottie.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/aurora_background.dart';
import 'package:app/app/presentation/shared/widgets/brand_mark.dart';
import 'package:flutter/material.dart';
import 'package:flutter_animate/flutter_animate.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Animated splash: the pin drops, the brand appears and the session is restored meanwhile.
class SplashPage extends StatelessWidget {
  const SplashPage({super.key});

  @override
  Widget build(BuildContext context) {
    final text = Theme.of(context).textTheme;
    return BlocListener<SplashController, String?>(
      listener: (context, target) {
        if (target != null) context.goTo(target);
      },
      child: Scaffold(
        body: AuroraBackground(
          child: SafeArea(
            child: Column(
              children: [
                const Spacer(flex: 3),
                const BoviLottie(BoviAnimation.pin, size: 200, loopFrom: 0.51),
                const BrandMark(size: 46)
                    .animate()
                    .fadeIn(delay: 600.ms, duration: BoviMotion.slow)
                    .scaleXY(begin: 0.85, curve: BoviMotion.emphasized)
                    .then(delay: 200.ms)
                    .shimmer(duration: 1200.ms, color: Colors.white.withValues(alpha: 0.5)),
                const SizedBox(height: BoviSpace.sm),
                Text('Rastreamento inteligente de bovinos', style: text.bodyMedium)
                    .animate()
                    .fadeIn(delay: 900.ms, duration: BoviMotion.slow)
                    .slideY(begin: 0.5, curve: BoviMotion.emphasized),
                const Spacer(flex: 3),
                SizedBox(
                  width: 120,
                  child: ClipRRect(
                    borderRadius: BorderRadius.circular(8),
                    child: const LinearProgressIndicator(minHeight: 3, backgroundColor: BoviColors.surfaceHigh),
                  ),
                ).animate().fadeIn(delay: 1200.ms),
                const SizedBox(height: BoviSpace.lg),
                Text('AgroLab CRIA · ETEAAV · FACEPE',
                        style: text.bodySmall?.copyWith(color: BoviColors.textMuted, letterSpacing: 1.2))
                    .animate()
                    .fadeIn(delay: 1400.ms),
                const SizedBox(height: BoviSpace.xl),
              ],
            ),
          ),
        ),
      ),
    );
  }
}
