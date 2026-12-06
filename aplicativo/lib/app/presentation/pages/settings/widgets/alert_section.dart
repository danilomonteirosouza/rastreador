import 'package:app/app/presentation/pages/settings/settings_controller.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/bovi_text_field.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:app/app/presentation/shared/widgets/section_header.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

/// WhatsApp phone that receives the alerts (saved when the field loses focus).
class AlertSection extends StatefulWidget {
  const AlertSection({super.key});

  @override
  State<AlertSection> createState() => _AlertSectionState();
}

class _AlertSectionState extends State<AlertSection> {
  late final _phone = TextEditingController(text: context.read<SettingsStore>().state.alertPhone);

  @override
  void dispose() {
    _phone.dispose();
    super.dispose();
  }

  void _save() => context.read<SettingsController>().savePhone(_phone.text);

  @override
  Widget build(BuildContext context) {
    return GlassCard(
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.stretch,
        children: [
          const SectionHeader(
            title: 'Alertas',
            subtitle: 'WhatsApp que recebe saída da área e falta de sinal',
            icon: Icons.notifications_active_rounded,
          ),
          const SizedBox(height: BoviSpace.lg),
          Focus(
            onFocusChange: (focused) {
              if (!focused) _save();
            },
            child: BoviTextField(
              controller: _phone,
              label: 'Telefone com DDI e DDD',
              hint: '5581999999999',
              icon: Icons.phone_iphone_rounded,
              keyboardType: TextInputType.phone,
              textInputAction: TextInputAction.done,
              onSubmitted: (_) => _save(),
            ),
          ),
        ],
      ),
    );
  }
}
