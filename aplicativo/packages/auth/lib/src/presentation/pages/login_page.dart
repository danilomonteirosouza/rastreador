import 'package:bovitrace_ui/bovitrace_ui.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

import '../cubit/auth_cubit.dart';
import 'register_page.dart';

/// Tela de entrada: marca animada, cartão de vidro com e-mail e senha.
class LoginPage extends StatefulWidget {
  const LoginPage({super.key, required this.onAuthenticated});

  /// Chamado depois do login (ou do cadastro) concluído.
  final VoidCallback onAuthenticated;

  @override
  State<LoginPage> createState() => _LoginPageState();
}

class _LoginPageState extends State<LoginPage> {
  final _email = TextEditingController();
  final _password = TextEditingController();

  @override
  void dispose() {
    _email.dispose();
    _password.dispose();
    super.dispose();
  }

  Future<void> _submit() async {
    FocusScope.of(context).unfocus();
    final ok = await context.read<AuthCubit>().login(email: _email.text, password: _password.text);
    if (ok && mounted) widget.onAuthenticated();
  }

  void _openRegister() {
    Navigator.of(context).push(BoviRoutes.sharedAxis(
      BlocProvider.value(
        value: context.read<AuthCubit>(),
        child: RegisterPage(onAuthenticated: widget.onAuthenticated),
      ),
    ));
  }

  @override
  Widget build(BuildContext context) {
    final busy = context.select((AuthCubit c) => c.state.busy);
    final errorId = context.select((AuthCubit c) => c.state.errorId);
    final text = Theme.of(context).textTheme;

    return BlocListener<AuthCubit, AuthState>(
      listenWhen: (a, b) => a.errorId != b.errorId && b.error != null,
      listener: (context, s) => ScaffoldMessenger.of(context).showSnackBar(SnackBar(content: Text(s.error!))),
      child: Scaffold(
        resizeToAvoidBottomInset: true,
        body: AuroraBackground(
          child: SafeArea(
            child: Center(
              child: SingleChildScrollView(
                padding: const EdgeInsets.symmetric(horizontal: BoviSpace.xl, vertical: BoviSpace.xl),
                child: AutofillGroup(
                  child: Column(
                    crossAxisAlignment: CrossAxisAlignment.stretch,
                    children: [
                      const Center(child: BoviLottie(BoviAnimation.pin, size: 150, loopFrom: 0.51)),
                      const Center(child: BrandMark(size: 42))
                          .animate()
                          .fadeIn(duration: BoviMotion.slow, delay: 250.ms)
                          .slideY(begin: 0.3, curve: BoviMotion.emphasized),
                      const SizedBox(height: BoviSpace.sm),
                      Text('Rastreamento inteligente de bovinos',
                              textAlign: TextAlign.center, style: text.bodyMedium)
                          .animate()
                          .fadeIn(duration: BoviMotion.slow, delay: 380.ms),
                      const SizedBox(height: BoviSpace.xxl),
                      GlassCard(
                        padding: const EdgeInsets.all(BoviSpace.xl),
                        child: Column(
                          crossAxisAlignment: CrossAxisAlignment.stretch,
                          children: [
                            Text('Entrar', style: text.headlineSmall),
                            const SizedBox(height: BoviSpace.xs),
                            Text('Acesse a central de monitoramento', style: text.bodyMedium),
                            const SizedBox(height: BoviSpace.xl),
                            BoviTextField(
                              controller: _email,
                              label: 'E-mail',
                              icon: Icons.alternate_email_rounded,
                              keyboardType: TextInputType.emailAddress,
                              autofillHints: const [AutofillHints.email],
                            ),
                            const SizedBox(height: BoviSpace.md),
                            BoviTextField(
                              controller: _password,
                              label: 'Senha',
                              icon: Icons.lock_rounded,
                              obscure: true,
                              textInputAction: TextInputAction.done,
                              autofillHints: const [AutofillHints.password],
                              onSubmitted: (_) => _submit(),
                            ),
                            const SizedBox(height: BoviSpace.xl),
                            BoviButton(
                              label: 'Entrar',
                              icon: Icons.arrow_forward_rounded,
                              loading: busy,
                              onPressed: _submit,
                            ),
                          ],
                        ),
                      )
                          .animate(key: ValueKey(errorId))
                          .shake(hz: errorId == 0 ? 0 : 5, offset: const Offset(8, 0), duration: 450.ms)
                          .animate()
                          .fadeIn(duration: BoviMotion.slow, delay: 480.ms)
                          .slideY(begin: 0.12, curve: BoviMotion.emphasized),
                      const SizedBox(height: BoviSpace.lg),
                      Row(
                        mainAxisAlignment: MainAxisAlignment.center,
                        children: [
                          Text('Ainda não tem conta?', style: text.bodyMedium),
                          TextButton(onPressed: _openRegister, child: const Text('Criar conta')),
                        ],
                      ).animate().fadeIn(delay: 650.ms),
                    ],
                  ),
                ),
              ),
            ),
          ),
        ),
      ),
    );
  }
}
