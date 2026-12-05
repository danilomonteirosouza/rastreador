import 'package:bovitrace_ui/bovitrace_ui.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

import '../../domain/auth_validators.dart';
import '../cubit/auth_cubit.dart';

/// Cadastro: nome, e-mail, senha (com medidor de força) e confirmação.
/// Ao concluir, exibe a animação de sucesso e segue para o aplicativo.
class RegisterPage extends StatefulWidget {
  const RegisterPage({super.key, required this.onAuthenticated});

  final VoidCallback onAuthenticated;

  @override
  State<RegisterPage> createState() => _RegisterPageState();
}

class _RegisterPageState extends State<RegisterPage> {
  final _name = TextEditingController();
  final _email = TextEditingController();
  final _password = TextEditingController();
  final _confirm = TextEditingController();
  Map<String, String?> _errors = const {};
  double _strength = 0;

  @override
  void dispose() {
    for (final c in [_name, _email, _password, _confirm]) {
      c.dispose();
    }
    super.dispose();
  }

  bool _validate() {
    final errors = {
      'name': AuthValidators.name(_name.text),
      'email': AuthValidators.email(_email.text),
      'password': AuthValidators.password(_password.text),
      'confirm': AuthValidators.confirmation(_password.text, _confirm.text),
    };
    setState(() => _errors = errors);
    return errors.values.every((e) => e == null);
  }

  Future<void> _submit() async {
    FocusScope.of(context).unfocus();
    if (!_validate()) return;
    final ok = await context.read<AuthCubit>().register(
          name: _name.text,
          email: _email.text,
          password: _password.text,
          confirmation: _confirm.text,
        );
    if (!ok || !mounted) return;
    await _celebrate();
    if (mounted) widget.onAuthenticated();
  }

  /// Animação de sucesso em tela cheia antes de entrar.
  Future<void> _celebrate() => showGeneralDialog<void>(
        context: context,
        barrierDismissible: false,
        barrierColor: BoviColors.background.withValues(alpha: 0.85),
        transitionDuration: BoviMotion.medium,
        pageBuilder: (dialogContext, _, __) => Center(
          child: Column(
            mainAxisSize: MainAxisSize.min,
            children: [
              BoviLottie(
                BoviAnimation.success,
                size: 180,
                repeat: false,
                onCompleted: () => Future.delayed(const Duration(milliseconds: 450), () {
                  if (dialogContext.mounted) Navigator.of(dialogContext).pop();
                }),
              ),
              const SizedBox(height: BoviSpace.md),
              Text('Conta criada!', style: Theme.of(dialogContext).textTheme.headlineSmall)
                  .animate()
                  .fadeIn(delay: 500.ms)
                  .slideY(begin: 0.4),
            ],
          ),
        ),
      );

  Color _strengthColor(double s) =>
      s < 0.45 ? BoviColors.danger : (s < 0.7 ? BoviColors.warning : BoviColors.success);

  String _strengthLabel(double s) => s < 0.45 ? 'Fraca' : (s < 0.7 ? 'Média' : 'Forte');

  @override
  Widget build(BuildContext context) {
    final busy = context.select((AuthCubit c) => c.state.busy);
    final text = Theme.of(context).textTheme;

    Widget staggered(Widget child, int i) => child
        .animate()
        .fadeIn(duration: BoviMotion.slow, delay: BoviMotion.stagger * i)
        .slideX(begin: 0.08, curve: BoviMotion.emphasized);

    return BlocListener<AuthCubit, AuthState>(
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
                        onTap: () => Navigator.of(context).pop(),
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
                        errorText: _errors['name'],
                      ),
                      2,
                    ),
                    const SizedBox(height: BoviSpace.md),
                    staggered(
                      BoviTextField(
                        controller: _email,
                        label: 'E-mail',
                        icon: Icons.alternate_email_rounded,
                        keyboardType: TextInputType.emailAddress,
                        autofillHints: const [AutofillHints.email],
                        errorText: _errors['email'],
                      ),
                      3,
                    ),
                    const SizedBox(height: BoviSpace.md),
                    staggered(
                      BoviTextField(
                        controller: _password,
                        label: 'Senha',
                        icon: Icons.lock_rounded,
                        obscure: true,
                        autofillHints: const [AutofillHints.newPassword],
                        errorText: _errors['password'],
                        onChanged: (v) => setState(() => _strength = AuthValidators.strength(v)),
                      ),
                      4,
                    ),
                    const SizedBox(height: BoviSpace.sm),
                    staggered(_StrengthBar(
                      value: _strength,
                      color: _strengthColor(_strength),
                      label: _password.text.isEmpty ? '' : _strengthLabel(_strength),
                    ), 5),
                    const SizedBox(height: BoviSpace.md),
                    staggered(
                      BoviTextField(
                        controller: _confirm,
                        label: 'Confirmar senha',
                        icon: Icons.verified_user_rounded,
                        obscure: true,
                        textInputAction: TextInputAction.done,
                        errorText: _errors['confirm'],
                        onSubmitted: (_) => _submit(),
                      ),
                      6,
                    ),
                    const SizedBox(height: BoviSpace.xl),
                    staggered(
                      BoviButton(label: 'Criar conta', icon: Icons.check_rounded, loading: busy, onPressed: _submit),
                      7,
                    ),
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

class _StrengthBar extends StatelessWidget {
  const _StrengthBar({required this.value, required this.color, required this.label});

  final double value;
  final Color color;
  final String label;

  @override
  Widget build(BuildContext context) {
    return Row(
      children: [
        Expanded(
          child: ClipRRect(
            borderRadius: BorderRadius.circular(8),
            child: TweenAnimationBuilder<double>(
              tween: Tween(end: value),
              duration: BoviMotion.medium,
              curve: BoviMotion.emphasized,
              builder: (_, v, __) => LinearProgressIndicator(
                value: v,
                minHeight: 6,
                backgroundColor: BoviColors.surfaceHigh,
                color: color,
              ),
            ),
          ),
        ),
        const SizedBox(width: BoviSpace.md),
        AnimatedSwitcher(
          duration: BoviMotion.fast,
          child: Text(label,
              key: ValueKey(label), style: TextStyle(color: color, fontSize: 12, fontWeight: FontWeight.w700)),
        ),
      ],
    );
  }
}
