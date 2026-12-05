import 'package:bovitrace_auth/bovitrace_auth.dart';
import 'package:bovitrace_ui/bovitrace_ui.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

import 'navigation.dart';

/// Splash animada: o pino cai, a marca surge e, enquanto isso, a sessão
/// lembrada é restaurada. Depois segue para o início ou para o login.
class SplashPage extends StatefulWidget {
  const SplashPage({super.key});

  @override
  State<SplashPage> createState() => _SplashPageState();
}

class _SplashPageState extends State<SplashPage> {
  static const _minimumDuration = Duration(milliseconds: 2600);

  @override
  void initState() {
    super.initState();
    _start();
  }

  Future<void> _start() async {
    final auth = context.read<AuthCubit>();
    await Future.wait([auth.restoreSession(), Future<void>.delayed(_minimumDuration)]);
    if (!mounted) return;
    if (auth.state.status == AuthStatus.authenticated) {
      AppNavigation.goHome(context);
    } else {
      AppNavigation.goLogin(context);
    }
  }

  @override
  Widget build(BuildContext context) {
    final text = Theme.of(context).textTheme;
    return Scaffold(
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
    );
  }
}
