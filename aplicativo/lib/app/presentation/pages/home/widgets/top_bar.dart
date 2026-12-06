import 'package:app/app/presentation/navigation/app_navigator.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/home/widgets/connection_pill.dart';
import 'package:app/app/presentation/services/auth_session.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:app/app/presentation/shared/widgets/pressable.dart';
import 'package:flutter/material.dart';
import 'package:flutter_animate/flutter_animate.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Glass top bar: avatar, greeting, connection state and settings shortcut.
class TopBar extends StatelessWidget {
  const TopBar({super.key});

  @override
  Widget build(BuildContext context) {
    final user = context.select((AuthSession a) => a.state.user);
    return GlassCard(
      padding: const EdgeInsets.symmetric(horizontal: BoviSpace.md, vertical: BoviSpace.sm + 2),
      child: Row(
        children: [
          Container(
            width: 42,
            height: 42,
            alignment: Alignment.center,
            decoration: const BoxDecoration(shape: BoxShape.circle, gradient: BoviColors.brandGradient),
            child: Text(user?.initials ?? '?',
                style: const TextStyle(color: BoviColors.background, fontWeight: FontWeight.w900)),
          ),
          const SizedBox(width: BoviSpace.md),
          Expanded(
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text('Olá, ${user?.firstName ?? 'produtor'}',
                    maxLines: 1, overflow: TextOverflow.ellipsis, style: const TextStyle(fontWeight: FontWeight.w800, fontSize: 16)),
                const Text('Monitoramento', style: TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
              ],
            ),
          ),
          const ConnectionPill(),
          if (context.canOpen(Routes.settings)) ...[
            const SizedBox(width: BoviSpace.sm),
            Pressable(
              onTap: () => context.pushTo(Routes.settings),
              child: Container(
                padding: const EdgeInsets.all(10),
                decoration: BoxDecoration(color: BoviColors.surfaceHigh, borderRadius: BorderRadius.circular(14)),
                child: const Icon(Icons.tune_rounded, color: BoviColors.textPrimary, size: 22),
              ),
            ),
          ],
        ],
      ),
    ).animate().fadeIn(duration: BoviMotion.slow).slideY(begin: -0.4, curve: BoviMotion.emphasized);
  }
}
