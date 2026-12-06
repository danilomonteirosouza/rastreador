import 'package:app/app/core/errors/result.dart';
import 'package:app/app/core/utils/phone_number.dart';
import 'package:app/app/domain/entities/app_settings.dart';
import 'package:app/app/domain/entities/device_config.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/presentation/services/auth_session.dart';
import 'package:app/app/presentation/services/herd_session.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:app/app/presentation/shared/widgets/section_header.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';
import 'package:get_it/get_it.dart';

String roleLabel(AppRole r) => switch (r) {
      AppRole.admin => 'Administrador',
      AppRole.manager => 'Gestor',
      AppRole.employee => 'Funcionário',
    };

/// Phones that receive the SMS of every board, of every team and area.
class SupervisionSection extends StatelessWidget {
  const SupervisionSection({super.key});

  /// The team's (or the general) phone takes one of the board's slots.
  static const maxPhones = DeviceConfig.maxRecipients - 1;

  Future<void> _add(BuildContext context, List<String> current) async {
    final field = TextEditingController();
    final phone = await showDialog<String>(
      context: context,
      builder: (c) => AlertDialog(
        title: const Text('Celular da supervisão'),
        content: TextField(
          controller: field,
          autofocus: true,
          keyboardType: TextInputType.phone,
          decoration: const InputDecoration(labelText: 'Celular com DDI e DDD', hintText: '5581999999999'),
        ),
        actions: [
          TextButton(onPressed: () => Navigator.pop(c), child: const Text('Cancelar')),
          FilledButton(onPressed: () => Navigator.pop(c, PhoneNumber.digits(field.text)), child: const Text('Adicionar')),
        ],
      ),
    );
    if (phone == null || phone.length < 10 || current.contains(phone)) return;
    await GetIt.instance<HerdSession>().saveSupervision([...current, phone]);
  }

  @override
  Widget build(BuildContext context) {
    final phones = context.select((HerdSession h) => h.state.supervision);
    return GlassCard(
      child: Column(crossAxisAlignment: CrossAxisAlignment.stretch, children: [
        SectionHeader(
          title: 'Celulares da supervisão',
          subtitle: 'Recebem os SMS de todas as placas, de todas as equipes e áreas',
          icon: Icons.supervisor_account_rounded,
          trailing: phones.length < maxPhones
              ? IconButton(
                  tooltip: 'Adicionar celular',
                  onPressed: () => _add(context, phones),
                  icon: const Icon(Icons.add_circle_rounded, color: BoviColors.mint),
                )
              : null,
        ),
        const SizedBox(height: BoviSpace.sm),
        if (phones.isEmpty)
          const Text('Nenhum. Cada placa avisa só o celular da equipe dela (ou o número geral).',
              style: TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
        for (final p in phones)
          ListTile(
            contentPadding: EdgeInsets.zero,
            leading: const Icon(Icons.phone_iphone_rounded, color: BoviColors.mint),
            title: Text('+$p'),
            trailing: IconButton(
              tooltip: 'Remover',
              onPressed: () => GetIt.instance<HerdSession>().saveSupervision([...phones]..remove(p)),
              icon: const Icon(Icons.delete_outline_rounded),
            ),
          ),
        const SizedBox(height: BoviSpace.sm),
        const Text(
          'Até $maxPhones números. As placas recebem a lista pelo ar; cada destinatário é um SMS a mais no chip da placa.',
          style: TextStyle(color: BoviColors.textMuted, fontSize: 11),
        ),
      ]),
    );
  }
}

/// The profile of whoever is signed in (given by the Admin).
class ProfileSection extends StatelessWidget {
  const ProfileSection({super.key});

  @override
  Widget build(BuildContext context) {
    final s = context.watch<SettingsStore>().state;
    final team = context.select((HerdSession h) => h.state.teamById(s.teamId));
    final waiting = s.isEmployee && team == null;
    return GlassCard(
      child: Row(children: [
        Icon(waiting ? Icons.hourglass_top_rounded : Icons.verified_user_rounded, color: waiting ? BoviColors.warning : BoviColors.mint),
        const SizedBox(width: BoviSpace.md),
        Expanded(
          child: Column(crossAxisAlignment: CrossAxisAlignment.start, children: [
            Text('Seu perfil: ${roleLabel(s.role)}${team == null ? '' : ' · ${team.name}'}', style: const TextStyle(fontWeight: FontWeight.w800)),
            Text(
              waiting
                  ? 'Peça ao administrador para cadastrar o seu e-mail e a sua equipe.'
                  : 'Definido pelo administrador em Conta → Usuários.',
              style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12),
            ),
          ]),
        ),
      ]),
    );
  }
}

/// Admin: who may use the app and with which profile (by e-mail).
class UsersSection extends StatelessWidget {
  const UsersSection({super.key});

  Future<void> _edit(BuildContext context, {UserAccess? user}) async {
    final herd = GetIt.instance<HerdSession>();
    final teams = herd.state.teams;
    final email = TextEditingController(text: user?.email ?? '');
    final name = TextEditingController(text: user?.name ?? '');
    var role = user?.role ?? AppRole.employee;
    String? teamId = user?.teamId;
    final ok = await showDialog<bool>(
      context: context,
      builder: (c) => StatefulBuilder(
        builder: (c, set) => AlertDialog(
          title: Text(user == null ? 'Novo usuário' : 'Editar usuário'),
          content: SingleChildScrollView(
            child: Column(mainAxisSize: MainAxisSize.min, children: [
              TextField(
                controller: email,
                enabled: user == null,
                keyboardType: TextInputType.emailAddress,
                decoration: const InputDecoration(labelText: 'E-mail usado no login'),
              ),
              TextField(controller: name, decoration: const InputDecoration(labelText: 'Nome')),
              const SizedBox(height: BoviSpace.md),
              DropdownButtonFormField<AppRole>(
                initialValue: role,
                decoration: const InputDecoration(labelText: 'Perfil'),
                items: [for (final r in AppRole.values) DropdownMenuItem(value: r, child: Text(roleLabel(r)))],
                onChanged: (v) => set(() => role = v ?? role),
              ),
              if (role == AppRole.employee)
                DropdownButtonFormField<String>(
                  initialValue: teams.any((t) => t.id == teamId) ? teamId : null,
                  decoration: const InputDecoration(labelText: 'Equipe'),
                  hint: Text(teams.isEmpty ? 'Crie uma equipe no menu Equipes' : 'Escolha a equipe'),
                  items: [for (final t in teams) DropdownMenuItem(value: t.id, child: Text(t.name))],
                  onChanged: (v) => set(() => teamId = v),
                ),
            ]),
          ),
          actions: [
            TextButton(onPressed: () => Navigator.pop(c, false), child: const Text('Cancelar')),
            FilledButton(onPressed: () => Navigator.pop(c, email.text.contains('@')), child: const Text('Salvar')),
          ],
        ),
      ),
    );
    if (ok != true) return;
    final r = await herd.saveUser(UserAccess(
      email: email.text.trim().toLowerCase(),
      name: name.text.trim(),
      role: role,
      teamId: role == AppRole.employee ? teamId : null,
    ));
    if (r case Failure(:final message) when context.mounted) {
      ScaffoldMessenger.of(context).showSnackBar(SnackBar(content: Text(message)));
    }
  }

  @override
  Widget build(BuildContext context) {
    final herd = context.watch<HerdSession>().state;
    final me = GetIt.instance<AuthSession>().state.user?.email ?? '';
    return GlassCard(
      child: Column(crossAxisAlignment: CrossAxisAlignment.stretch, children: [
        SectionHeader(
          title: 'Usuários e perfis',
          subtitle: 'Quem usa o app: Administrador, Gestor ou Funcionário',
          icon: Icons.manage_accounts_rounded,
          trailing: IconButton(
            tooltip: 'Novo usuário',
            onPressed: () => _edit(context),
            icon: const Icon(Icons.person_add_alt_1_rounded, color: BoviColors.mint),
          ),
        ),
        const SizedBox(height: BoviSpace.sm),
        for (final u in herd.users)
          ListTile(
            contentPadding: EdgeInsets.zero,
            leading: Icon(
              switch (u.role) {
                AppRole.admin => Icons.shield_rounded,
                AppRole.manager => Icons.admin_panel_settings_rounded,
                AppRole.employee => Icons.person_pin_circle_rounded,
              },
              color: BoviColors.mint,
            ),
            title: Text(u.name.isEmpty ? u.email : u.name),
            subtitle: Text(
              '${u.email} · ${roleLabel(u.role)}${u.role == AppRole.employee ? ' · ${herd.teamById(u.teamId)?.name ?? 'sem equipe'}' : ''}',
              style: const TextStyle(fontSize: 11),
            ),
            trailing: PopupMenuButton<String>(
              onSelected: (v) async {
                if (v == 'edit') return _edit(context, user: u);
                final r = await GetIt.instance<HerdSession>().removeUser(u.id);
                if (r case Failure(:final message) when context.mounted) {
                  ScaffoldMessenger.of(context).showSnackBar(SnackBar(content: Text(message)));
                }
              },
              itemBuilder: (_) => [
                const PopupMenuItem(value: 'edit', child: Text('Editar')),
                if (u.id != UserAccess.keyOf(me)) const PopupMenuItem(value: 'remove', child: Text('Remover')),
              ],
            ),
          ),
        const SizedBox(height: BoviSpace.sm),
        const Text(
          'A pessoa entra com o e-mail cadastrado aqui; a senha fica só no celular dela. '
          'Quem não está na lista entra sem acesso aos animais até ser liberado.',
          style: TextStyle(color: BoviColors.textMuted, fontSize: 11),
        ),
      ]),
    );
  }
}
