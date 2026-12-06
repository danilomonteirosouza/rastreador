import 'package:app/app/presentation/pages/login/login_controller.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/bovi_button.dart';
import 'package:app/app/presentation/shared/widgets/bovi_text_field.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:flutter/material.dart';
import 'package:flutter_animate/flutter_animate.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Glass card with the sign-in fields; shakes on error.
class LoginForm extends StatefulWidget {
  const LoginForm({super.key, required this.onSignedIn});

  final VoidCallback onSignedIn;

  @override
  State<LoginForm> createState() => _LoginFormState();
}

class _LoginFormState extends State<LoginForm> {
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
    final ok = await context.read<LoginController>().submit(email: _email.text, password: _password.text);
    if (ok && mounted) widget.onSignedIn();
  }

  @override
  Widget build(BuildContext context) {
    final state = context.watch<LoginController>().state;
    final text = Theme.of(context).textTheme;
    return AutofillGroup(
      child: GlassCard(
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
            BoviButton(label: 'Entrar', icon: Icons.arrow_forward_rounded, loading: state.busy, onPressed: _submit),
          ],
        ),
      )
          .animate(key: ValueKey(state.errorId))
          .shake(hz: state.errorId == 0 ? 0 : 5, offset: const Offset(8, 0), duration: 450.ms)
          .animate()
          .fadeIn(duration: BoviMotion.slow, delay: 480.ms)
          .slideY(begin: 0.12, curve: BoviMotion.emphasized),
    );
  }
}
