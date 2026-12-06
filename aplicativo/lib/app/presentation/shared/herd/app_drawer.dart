import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/presentation/navigation/app_navigator.dart';
import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/services/auth_session.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/brand_mark.dart';
import 'package:flutter/material.dart';
import 'package:flutter_animate/flutter_animate.dart';
import 'package:get_it/get_it.dart';

/// Side menu (☰): the app sections. Sections the profile cannot use are
/// hidden; sections whose screen was removed are hidden too.
class AppDrawer extends StatelessWidget {
  const AppDrawer({super.key, required this.current});

  /// Route of the screen that opened the menu.
  final String current;

  @override
  Widget build(BuildContext context) {
    final di = GetIt.instance;
    final user = di<AuthSession>().state.user;
    final settings = di<SettingsStore>().state;
    final herd = di<HerdSession>().state;
    final manager = settings.canManage;
    final team = herd.teamById(settings.teamId);

    final items = <(String, IconData, String, String?)>[
      (Routes.home, Icons.map_rounded, 'Mapa', null),
      (Routes.herd, Icons.pets_rounded, 'Rebanho', '${herd.trackers.length}'),
      (Routes.commands, Icons.toggle_on_rounded, 'Comandos', null),
      if (manager) (Routes.teams, Icons.groups_rounded, 'Equipes', herd.teams.isEmpty ? null : '${herd.teams.length}'),
      if (manager) (Routes.areas, Icons.crop_free_rounded, 'Áreas', herd.areas.isEmpty ? null : '${herd.areas.length}'),
      (Routes.settings, Icons.tune_rounded, 'Ajustes', null),
    ];

    return Drawer(
      backgroundColor: BoviColors.surface,
      child: SafeArea(
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            Padding(
              padding: const EdgeInsets.fromLTRB(BoviSpace.xl, BoviSpace.xl, BoviSpace.xl, BoviSpace.lg),
              child: Row(children: [
                const BrandMark(size: 42),
                const SizedBox(width: BoviSpace.md),
                Expanded(
                  child: Column(crossAxisAlignment: CrossAxisAlignment.start, children: [
                    Text(user?.name ?? 'BoviTrace',
                        maxLines: 1, overflow: TextOverflow.ellipsis, style: const TextStyle(fontWeight: FontWeight.w900, fontSize: 16)),
                    Text(
                      switch (settings.role) {
                        AppRole.admin => 'Administrador',
                        AppRole.manager => 'Gestor',
                        AppRole.employee => team == null ? 'Aguardando liberação do administrador' : 'Funcionário · ${team.name}',
                      },
                      style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12),
                    ),
                  ]),
                ),
              ]),
            ),
            const Divider(color: BoviColors.glassBorder, height: 1),
            const SizedBox(height: BoviSpace.sm),
            for (var i = 0; i < items.length; i++)
              if (context.canOpen(items[i].$1))
                _DrawerItem(
                  icon: items[i].$2,
                  label: items[i].$3,
                  badge: items[i].$4,
                  selected: items[i].$1 == current,
                  onTap: () {
                    Navigator.of(context).pop();
                    if (items[i].$1 == current) return;
                    if (items[i].$1 == Routes.home) {
                      context.goTo(Routes.home);
                    } else {
                      context.pushTo(items[i].$1);
                    }
                  },
                ).animate().fadeIn(delay: BoviMotion.stagger * i).slideX(begin: -0.1, curve: BoviMotion.emphasized),
            const Spacer(),
            const Padding(
              padding: EdgeInsets.all(BoviSpace.xl),
              child: Text('BoviTrace v4 · AgroLab CRIA', style: TextStyle(color: BoviColors.textMuted, fontSize: 11)),
            ),
          ],
        ),
      ),
    );
  }
}

class _DrawerItem extends StatelessWidget {
  const _DrawerItem({required this.icon, required this.label, this.badge, required this.selected, required this.onTap});

  final IconData icon;
  final String label;
  final String? badge;
  final bool selected;
  final VoidCallback onTap;

  @override
  Widget build(BuildContext context) => Padding(
        padding: const EdgeInsets.symmetric(horizontal: BoviSpace.md, vertical: 2),
        child: ListTile(
          shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(BoviRadius.md)),
          tileColor: selected ? BoviColors.mint.withValues(alpha: 0.10) : null,
          leading: Icon(icon, color: selected ? BoviColors.mint : BoviColors.textSecondary),
          title: Text(label, style: TextStyle(fontWeight: FontWeight.w700, color: selected ? BoviColors.mint : BoviColors.textPrimary)),
          trailing: badge == null
              ? null
              : Container(
                  padding: const EdgeInsets.symmetric(horizontal: 8, vertical: 2),
                  decoration: BoxDecoration(color: BoviColors.surfaceHigh, borderRadius: BorderRadius.circular(12)),
                  child: Text(badge!, style: const TextStyle(fontSize: 12, fontWeight: FontWeight.w800)),
                ),
          onTap: onTap,
        ),
      );
}
