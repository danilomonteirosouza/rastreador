import 'package:app/app/presentation/navigation/app_navigator.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/register/register_controller.dart';
import 'package:app/app/presentation/pages/register/widgets/password_strength_bar.dart';
import 'package:app/app/presentation/pages/register/widgets/success_overlay.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/aurora_background.dart';
import 'package:app/app/presentation/shared/widgets/bovi_button.dart';
import 'package:app/app/presentation/shared/widgets/bovi_text_field.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:app/app/presentation/shared/widgets/pressable.dart';
import 'package:flutter/material.dart';
import 'package:flutter_animate/flutter_animate.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Account creation: name, e-mail, password (with strength meter) and confirmation.
class RegisterPage extends StatefulWidget {
  const RegisterPage({super.key});

  @override
  State<RegisterPage> createState() => _RegisterPageState();
}

class _RegisterPageState extends State<RegisterPage> {
  final _name = TextEditingController();
  final _email = TextEditingController();
  final _password = TextEditingController();
  final _confirm = TextEditingController();

  @override
  void dispose() {
    for (final c in [_name, _email, _password, _confirm]) {
      c.dispose();
    }
    super.dispose();
  }

  Future<void> _submit() async {
    FocusScope.of(context).unfocus();
    final ok = await context.read<RegisterController>().submit(
          name: _name.text,
          email: _email.text,
          password: _password.text,
          confirmation: _confirm.text,
        );
    if (!ok || !mounted) return;
    await showSuccessOverlay(context, message: 'Conta criada!');
    if (mounted) context.goTo(Routes.home);
  }

  @override
  Widget build(BuildContext context) {
    final state = context.watch<RegisterController>().state;
    final text = Theme.of(context).textTheme;
    Widget staggered(Widget child, int i) => child
        .animate()
        .fadeIn(duration: BoviMotion.slow, delay: BoviMotion.stagger * i)
        .slideX(begin: 0.08, curve: BoviMotion.emphasized);

    return BlocListener<RegisterController, RegisterState>(
      listenWhen: (a, b) => a.errorId != b.errorId && b.error != null,
      listener: (context, s) => ScaffoldMessenger.of(context).showSnackBar(SnackBar(content: Text(s.error!))),
      child: Scaffold(
        body: AuroraBackground(
          intensity: 0.8,
          child: SafeArea(
            child: SingleChildScrollView(
              padding: const EdgeInsets.all(BoviSpace.xl),
              child: AutofillGroup(
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.stretch,
                  children: [
                    Align(
                      alignment: Alignment.centerLeft,
                      child: Pressable(
                        onTap: () => Navigator.of(context).maybePop(),
                        child: const GlassCard(
                          padding: EdgeInsets.all(BoviSpace.md),
                          radius: 16,
                          child: Icon(Icons.arrow_back_rounded, color: BoviColors.textPrimary),
                        ),
                      ),
                    ),
                    const SizedBox(height: BoviSpace.xl),
                    staggered(Text('Criar conta', style: text.headlineMedium), 0),
                    const SizedBox(height: BoviSpace.xs),
                    staggered(Text('Seus dados ficam salvos somente neste aparelho.', style: text.bodyMedium), 1),
                    const SizedBox(height: BoviSpace.xl),
                    staggered(
                        BoviTextField(
                            controller: _name,
                            label: 'Nome completo',
                            icon: Icons.person_rounded,
                            autofillHints: const [AutofillHints.name],
                            errorText: state.fieldErrors['name']),
                        2),
                    const SizedBox(height: BoviSpace.md),
                    staggered(
                        BoviTextField(
                            controller: _email,
                            label: 'E-mail',
                            icon: Icons.alternate_email_rounded,
                            keyboardType: TextInputType.emailAddress,
                            autofillHints: const [AutofillHints.email],
                            errorText: state.fieldErrors['email']),
                        3),
                    const SizedBox(height: BoviSpace.md),
                    staggered(
                        BoviTextField(
                          controller: _password,
                          label: 'Senha',
                          icon: Icons.lock_rounded,
                          obscure: true,
                          autofillHints: const [AutofillHints.newPassword],
                          errorText: state.fieldErrors['password'],
                          onChanged: context.read<RegisterController>().passwordChanged,
                        ),
                        4),
                    const SizedBox(height: BoviSpace.sm),
                    staggered(PasswordStrengthBar(value: state.strength, visible: _password.text.isNotEmpty), 5),
                    const SizedBox(height: BoviSpace.md),
                    staggered(
                        BoviTextField(
                          controller: _confirm,
                          label: 'Confirmar senha',
                          icon: Icons.verified_user_rounded,
                          obscure: true,
                          textInputAction: TextInputAction.done,
                          errorText: state.fieldErrors['confirm'],
                          onSubmitted: (_) => _submit(),
                        ),
                        6),
                    const SizedBox(height: BoviSpace.xl),
                    staggered(
                        BoviButton(label: 'Criar conta', icon: Icons.check_rounded, loading: state.busy, onPressed: _submit),
                        7),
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
