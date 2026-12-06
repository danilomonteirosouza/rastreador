import 'package:app/app/presentation/navigation/app_navigator.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/login/login_controller.dart';
import 'package:app/app/presentation/pages/login/widgets/login_form.dart';
import 'package:app/app/presentation/shared/animations/bovi_lottie.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/aurora_background.dart';
import 'package:app/app/presentation/shared/widgets/brand_mark.dart';
import 'package:flutter/material.dart';
import 'package:flutter_animate/flutter_animate.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Sign-in screen: animated brand and a glass card with e-mail and password.
class LoginPage extends StatelessWidget {
  const LoginPage({super.key});

  @override
  Widget build(BuildContext context) {
    final text = Theme.of(context).textTheme;
    return BlocListener<LoginController, LoginState>(
      listenWhen: (a, b) => a.errorId != b.errorId && b.error != null,
      listener: (context, s) => ScaffoldMessenger.of(context).showSnackBar(SnackBar(content: Text(s.error!))),
      child: Scaffold(
        body: AuroraBackground(
          child: SafeArea(
            child: Center(
              child: SingleChildScrollView(
                padding: const EdgeInsets.all(BoviSpace.xl),
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.stretch,
                  children: [
                    const Center(child: BoviLottie(BoviAnimation.pin, size: 150, loopFrom: 0.51)),
                    const Center(child: BrandMark(size: 42))
                        .animate()
                        .fadeIn(duration: BoviMotion.slow, delay: 250.ms)
                        .slideY(begin: 0.3, curve: BoviMotion.emphasized),
                    const SizedBox(height: BoviSpace.sm),
                    Text('Rastreamento inteligente de bovinos', textAlign: TextAlign.center, style: text.bodyMedium)
                        .animate()
                        .fadeIn(duration: BoviMotion.slow, delay: 380.ms),
                    const SizedBox(height: BoviSpace.xxl),
                    LoginForm(onSignedIn: () => context.goTo(Routes.home)),
                    const SizedBox(height: BoviSpace.lg),
                    if (context.canOpen(Routes.register))
                      Row(
                        mainAxisAlignment: MainAxisAlignment.center,
                        children: [
                          Text('Ainda não tem conta?', style: text.bodyMedium),
                          TextButton(onPressed: () => context.pushTo(Routes.register), child: const Text('Criar conta')),
                        ],
                      ).animate().fadeIn(delay: 650.ms),
                  ],
                ),
              ),
            ),
          ),
        ),
      ),
    );
  }
}
