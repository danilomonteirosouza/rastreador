import 'package:app/app/presentation/navigation/app_navigator.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/settings/settings_controller.dart';
import 'package:app/app/presentation/services/auth_session.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/bovi_button.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:app/app/presentation/shared/widgets/section_header.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Account data and sign-out.
class AccountSection extends StatelessWidget {
  const AccountSection({super.key});

  Future<void> _logout(BuildContext context) async {
    final confirmed = await showModalBottomSheet<bool>(
      context: context,
      backgroundColor: Colors.transparent,
      builder: (sheet) => Padding(
        padding: const EdgeInsets.all(BoviSpace.lg),
        child: GlassCard(
          padding: const EdgeInsets.all(BoviSpace.xl),
          child: Column(
            mainAxisSize: MainAxisSize.min,
            crossAxisAlignment: CrossAxisAlignment.stretch,
            children: [
              Text('Sair da conta?', style: Theme.of(sheet).textTheme.titleLarge),
              const SizedBox(height: BoviSpace.sm),
              const Text('A conexão com o broker será encerrada.', style: TextStyle(color: BoviColors.textSecondary)),
              const SizedBox(height: BoviSpace.xl),
              BoviButton(
                  label: 'Sair', icon: Icons.logout_rounded, style: BoviButtonStyle.danger, onPressed: () => Navigator.pop(sheet, true)),
              const SizedBox(height: BoviSpace.sm),
              BoviButton(label: 'Cancelar', style: BoviButtonStyle.ghost, onPressed: () => Navigator.pop(sheet, false)),
            ],
          ),
        ),
      ),
    );
    if (confirmed != true || !context.mounted) return;
    await context.read<SettingsController>().logout();
    if (context.mounted) context.goTo(Routes.login);
  }

  @override
  Widget build(BuildContext context) {
    final user = context.select((AuthSession a) => a.state.user);
    return GlassCard(
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.stretch,
        children: [
          const SectionHeader(title: 'Conta', subtitle: 'Dados salvos somente neste aparelho', icon: Icons.person_rounded),
          const SizedBox(height: BoviSpace.lg),
          Row(
            children: [
              Container(
                width: 52,
                height: 52,
                alignment: Alignment.center,
                decoration: const BoxDecoration(shape: BoxShape.circle, gradient: BoviColors.brandGradient),
                child: Text(user?.initials ?? '?',
                    style: const TextStyle(color: BoviColors.background, fontWeight: FontWeight.w900, fontSize: 18)),
              ),
              const SizedBox(width: BoviSpace.md),
              Expanded(
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Text(user?.name ?? '—', style: const TextStyle(fontWeight: FontWeight.w700, fontSize: 16)),
                    Text(user?.email ?? '', style: const TextStyle(color: BoviColors.textSecondary)),
                  ],
                ),
              ),
            ],
          ),
          const SizedBox(height: BoviSpace.lg),
          BoviButton(
              label: 'Sair da conta', icon: Icons.logout_rounded, style: BoviButtonStyle.danger, onPressed: () => _logout(context)),
        ],
      ),
    );
  }
}
