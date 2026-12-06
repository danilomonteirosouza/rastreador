import 'package:app/app/presentation/pages/settings/widgets/account_section.dart';
import 'package:app/app/presentation/pages/settings/widgets/alert_section.dart';
import 'package:app/app/presentation/pages/settings/widgets/connection_section.dart';
import 'package:app/app/presentation/pages/settings/widgets/geofence_section.dart';
import 'package:app/app/presentation/pages/settings/widgets/map_section.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/aurora_background.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:app/app/presentation/shared/widgets/pressable.dart';
import 'package:flutter/material.dart';
import 'package:flutter_animate/flutter_animate.dart';

/// Settings in sections: connection, geofence, alerts, map and account.
class SettingsPage extends StatelessWidget {
  const SettingsPage({super.key});

  @override
  Widget build(BuildContext context) {
    final text = Theme.of(context).textTheme;
    const sections = [ConnectionSection(), GeofenceSection(), AlertSection(), MapSection(), AccountSection()];
    return Scaffold(
      body: AuroraBackground(
        intensity: 0.55,
        child: SafeArea(
          child: CustomScrollView(
            physics: const BouncingScrollPhysics(),
            slivers: [
              SliverPadding(
                padding: const EdgeInsets.fromLTRB(BoviSpace.xl, BoviSpace.lg, BoviSpace.xl, 0),
                sliver: SliverToBoxAdapter(
                  child: Row(
                    children: [
                      Pressable(
                        onTap: () => Navigator.of(context).maybePop(),
                        child: const GlassCard(
                          padding: EdgeInsets.all(BoviSpace.md),
                          radius: 16,
                          child: Icon(Icons.arrow_back_rounded, color: BoviColors.textPrimary),
                        ),
                      ),
                      const SizedBox(width: BoviSpace.lg),
                      Text('Configurações', style: text.headlineSmall),
                    ],
                  ),
                ),
              ),
              SliverPadding(
                padding: const EdgeInsets.all(BoviSpace.xl),
                sliver: SliverList.list(children: [
                  for (var i = 0; i < sections.length; i++) ...[
                    sections[i]
                        .animate()
                        .fadeIn(duration: BoviMotion.slow, delay: BoviMotion.stagger * i)
                        .slideY(begin: 0.08, curve: BoviMotion.emphasized),
                    const SizedBox(height: BoviSpace.lg),
                  ],
                  const SizedBox(height: BoviSpace.lg),
                ]),
              ),
            ],
          ),
        ),
      ),
    );
  }
}
