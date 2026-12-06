import 'package:app/app/core/errors/result.dart';
import 'package:app/app/domain/entities/alert_recipient.dart';
import 'package:app/app/domain/repositories/alert_service.dart';
import 'package:app/app/domain/services/alert_service_registry.dart';
import 'package:app/app/presentation/pages/settings/settings_controller.dart';
import 'package:app/app/presentation/services/settings_store.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:app/app/presentation/shared/widgets/bovi_button.dart';
import 'package:app/app/presentation/shared/widgets/bovi_text_field.dart';
import 'package:app/app/presentation/shared/widgets/glass_card.dart';
import 'package:app/app/presentation/shared/widgets/pressable.dart';
import 'package:app/app/presentation/shared/widgets/section_header.dart';
import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';
import 'package:get_it/get_it.dart';

/// Alert service selection, its recipient fields and a test button.
/// Fields are saved when they lose focus.
class AlertSection extends StatefulWidget {
  const AlertSection({super.key});

  @override
  State<AlertSection> createState() => _AlertSectionState();
}

class _AlertSectionState extends State<AlertSection> {
  late final SettingsStore _store = context.read<SettingsStore>();
  late final _phone = TextEditingController(text: _store.state.alertPhone);
  late final _apiKey = TextEditingController(text: _store.state.alertApiKey);
  late final _chatId = TextEditingController(text: _store.state.alertChatId);
  bool _testing = false;
  bool _discovering = false;

  SettingsController get _controller => context.read<SettingsController>();

  @override
  void dispose() {
    _phone.dispose();
    _apiKey.dispose();
    _chatId.dispose();
    super.dispose();
  }

  Future<void> _saveFields() =>
      _controller.saveAlertRecipient(phone: _phone.text, apiKey: _apiKey.text, chatId: _chatId.text);

  void _snack(String text, {bool error = false}) {
    ScaffoldMessenger.of(context)
      ..hideCurrentSnackBar()
      ..showSnackBar(SnackBar(
        content: Text(text),
        backgroundColor: error ? BoviColors.danger.withValues(alpha: 0.95) : BoviColors.surfaceHigh,
      ));
  }

  Future<void> _sendTest(AlertService service) async {
    FocusScope.of(context).unfocus();
    setState(() => _testing = true);
    await _saveFields();
    final result = await _controller.sendTestAlert();
    if (!mounted) return;
    setState(() => _testing = false);
    switch (result) {
      case Success():
        _snack(service.isAutomatic ? 'Mensagem de teste enviada' : 'Mensagem de teste aberta para envio');
      case Failure(:final message):
        _snack(message, error: true);
    }
  }

  Future<void> _discover() async {
    setState(() => _discovering = true);
    final result = await _controller.discoverAlertChat();
    if (!mounted) return;
    setState(() => _discovering = false);
    switch (result) {
      case Success(:final value):
        _chatId.text = value;
        _snack('Chat identificado: $value');
      case Failure(:final message):
        _snack(message, error: true);
    }
  }

  @override
  Widget build(BuildContext context) {
    final registry = GetIt.instance<AlertServiceRegistry>();
    final selectedId = context.select((SettingsStore s) => s.state.alertServiceId);
    final service = registry.resolve(selectedId);
    final fields = service.requiredFields;

    return GlassCard(
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.stretch,
        children: [
          const SectionHeader(
            title: 'Alertas',
            subtitle: 'Como avisar saída da área e falta de sinal',
            icon: Icons.notifications_active_rounded,
          ),
          const SizedBox(height: BoviSpace.lg),
          for (final s in registry.services) ...[
            _ServiceTile(
              service: s,
              selected: s.id == service.id,
              onTap: s.isAvailable ? () => _controller.selectAlertService(s.id) : null,
            ),
            const SizedBox(height: BoviSpace.sm),
          ],
          AnimatedSize(
            duration: BoviMotion.medium,
            curve: BoviMotion.emphasized,
            alignment: Alignment.topCenter,
            child: Column(
              key: ValueKey(service.id),
              crossAxisAlignment: CrossAxisAlignment.stretch,
              children: [
                const SizedBox(height: BoviSpace.md),
                if (fields.contains(AlertField.phone)) ...[
                  _SavedField(
                    onSave: _saveFields,
                    child: BoviTextField(
                      controller: _phone,
                      label: 'Telefone com DDI e DDD',
                      hint: '5581999999999',
                      icon: Icons.phone_iphone_rounded,
                      keyboardType: TextInputType.phone,
                      textInputAction: TextInputAction.done,
                      onSubmitted: (_) => _saveFields(),
                    ),
                  ),
                  const SizedBox(height: BoviSpace.md),
                ],
                if (fields.contains(AlertField.apiKey)) ...[
                  _SavedField(
                    onSave: _saveFields,
                    child: BoviTextField(
                      controller: _apiKey,
                      label: 'Chave (apikey)',
                      icon: Icons.key_rounded,
                      obscure: true,
                      textInputAction: TextInputAction.done,
                      onSubmitted: (_) => _saveFields(),
                    ),
                  ),
                  const SizedBox(height: BoviSpace.md),
                ],
                if (fields.contains(AlertField.chatId)) ...[
                  Row(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      Expanded(
                        child: _SavedField(
                          onSave: _saveFields,
                          child: BoviTextField(
                            controller: _chatId,
                            label: 'ID do chat',
                            icon: Icons.forum_rounded,
                            keyboardType: TextInputType.number,
                            textInputAction: TextInputAction.done,
                            onSubmitted: (_) => _saveFields(),
                          ),
                        ),
                      ),
                      if (_controller.canDiscoverChat(service.id)) ...[
                        const SizedBox(width: BoviSpace.sm),
                        SizedBox(
                          width: 112,
                          child: BoviButton(
                            label: 'Detectar',
                            style: BoviButtonStyle.tonal,
                            loading: _discovering,
                            onPressed: _discover,
                          ),
                        ),
                      ],
                    ],
                  ),
                  const SizedBox(height: BoviSpace.md),
                ],
                Text(service.setupHint, style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
                const SizedBox(height: BoviSpace.md),
                BoviButton(
                  label: 'ENVIAR TESTE',
                  icon: Icons.send_rounded,
                  style: BoviButtonStyle.tonal,
                  loading: _testing,
                  onPressed: () => _sendTest(service),
                ),
              ],
            ),
          ),
        ],
      ),
    );
  }
}

/// Saves when the wrapped field loses focus.
class _SavedField extends StatelessWidget {
  const _SavedField({required this.onSave, required this.child});

  final Future<void> Function() onSave;
  final Widget child;

  @override
  Widget build(BuildContext context) => Focus(
        onFocusChange: (focused) {
          if (!focused) onSave();
        },
        child: child,
      );
}

class _ServiceTile extends StatelessWidget {
  const _ServiceTile({required this.service, required this.selected, this.onTap});

  final AlertService service;
  final bool selected;
  final VoidCallback? onTap;

  @override
  Widget build(BuildContext context) {
    final subtitle = service.isAvailable ? service.description : 'Configure as credenciais no secrets.dart';
    return Pressable(
      onTap: onTap,
      child: AnimatedOpacity(
        opacity: service.isAvailable ? 1 : 0.5,
        duration: BoviMotion.medium,
        child: AnimatedContainer(
          duration: BoviMotion.medium,
          curve: BoviMotion.emphasized,
          padding: const EdgeInsets.all(BoviSpace.md + 2),
          decoration: BoxDecoration(
            borderRadius: BorderRadius.circular(BoviRadius.md),
            color: selected ? BoviColors.mint.withValues(alpha: 0.10) : BoviColors.surfaceHigh.withValues(alpha: 0.5),
            border: Border.all(color: selected ? BoviColors.mint : BoviColors.glassBorder, width: selected ? 1.6 : 1),
          ),
          child: Row(
            children: [
              Icon(service.isAutomatic ? Icons.bolt_rounded : Icons.touch_app_rounded,
                  color: selected ? BoviColors.mint : BoviColors.textSecondary),
              const SizedBox(width: BoviSpace.md),
              Expanded(
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Text(service.displayName, style: const TextStyle(fontWeight: FontWeight.w700)),
                    Text(subtitle, style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12)),
                  ],
                ),
              ),
              AnimatedScale(
                scale: selected ? 1 : 0,
                duration: BoviMotion.medium,
                curve: Curves.easeOutBack,
                child: const Icon(Icons.check_circle_rounded, color: BoviColors.mint),
              ),
            ],
          ),
        ),
      ),
    );
  }
}
