import 'package:app/app/presentation/navigation/routes.dart';
import 'package:app/app/presentation/pages/settings/widgets/account_section.dart';
import 'package:app/app/presentation/pages/settings/widgets/alert_section.dart';
import 'package:app/app/presentation/pages/settings/widgets/boards_network_section.dart';
import 'package:app/app/presentation/pages/settings/widgets/connection_section.dart';
import 'package:app/app/presentation/pages/settings/widgets/data_role_section.dart';
import 'package:app/app/presentation/pages/settings/widgets/map_section.dart';
import 'package:app/app/presentation/pages/settings/widgets/people_sections.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/herd/app_drawer.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/aurora_background.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// Ajustes in tabs (nothing grows downwards): Servidor, Placas, Alertas, Mapa,
/// Conta – each profile sees only the tabs it may change.
class SettingsPage extends StatelessWidget {
  const SettingsPage({super.key});

  @override
  Widget build(BuildContext context) {
    final s = context.select((SettingsStore st) => (st.state.isAdmin, st.state.canManage));
    final (admin, manager) = s;
    // Tabs by profile: Admin all; manager Alertas/Mapa/Conta; employee Mapa/Conta.
    final tabs = <(IconData, String, List<Widget>)>[
      if (admin) (Icons.dns_rounded, 'Servidor', const [ConnectionSection(), DataRoleSection()]),
      if (admin) (Icons.memory_rounded, 'Placas', const [BoardsNetworkSection()]),
      if (manager) (Icons.notifications_active_rounded, 'Alertas', const [SupervisionSection(), AlertSection()]),
      (Icons.map_rounded, 'Mapa', const [MapSection()]),
      (Icons.person_rounded, 'Conta', [const ProfileSection(), if (admin) const UsersSection(), const AccountSection()]),
    ];
    Widget tab(List<Widget> children) => ListView(
          padding: const EdgeInsets.all(BoviSpace.lg),
          physics: const BouncingScrollPhysics(),
          children: [for (final c in children) ...[c, const SizedBox(height: BoviSpace.lg)]],
        );
    return DefaultTabController(
      key: ValueKey(tabs.length),
      length: tabs.length,
      child: Scaffold(
        drawer: const AppDrawer(current: Routes.settings),
        appBar: AppBar(
          title: const Text('Ajustes'),
          backgroundColor: BoviColors.background,
          bottom: TabBar(
            isScrollable: true,
            tabAlignment: TabAlignment.start,
            indicatorColor: BoviColors.mint,
            labelColor: BoviColors.mint,
            unselectedLabelColor: BoviColors.textSecondary,
            tabs: [for (final t in tabs) Tab(icon: Icon(t.$1, size: 20), text: t.$2)],
          ),
        ),
        body: AuroraBackground(
          intensity: 0.45,
          child: TabBarView(children: [for (final t in tabs) tab(t.$3)]),
        ),
      ),
    );
  }
}
