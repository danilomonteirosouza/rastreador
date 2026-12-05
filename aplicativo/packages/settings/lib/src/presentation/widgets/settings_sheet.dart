import 'package:flutter/material.dart';
import 'package:flutter_bloc/flutter_bloc.dart';

import '../../domain/app_settings.dart';
import '../cubit/settings_cubit.dart';

/// Opção de serviço de mapa exibida na lista (o módulo de configurações não
/// conhece o módulo de mapas; o shell informa as opções).
class MapProviderOption {
  const MapProviderOption({required this.id, required this.label});

  final String id;
  final String label;
}

/// Painel de configuração (broker, cerca, alerta e mapa).
///
/// As ações de conexão e de cerca são delegadas ao shell por callbacks; antes
/// de chamá-las, o painel aplica e salva o que foi digitado.
class SettingsSheet extends StatefulWidget {
  const SettingsSheet({
    super.key,
    required this.isConnected,
    required this.mapOptions,
    required this.onConnect,
    required this.onDisconnect,
    required this.onUseCurrentPositionAsCenter,
  });

  final bool isConnected;
  final List<MapProviderOption> mapOptions;
  final ValueChanged<AppSettings> onConnect;
  final VoidCallback onDisconnect;
  final ValueChanged<AppSettings> onUseCurrentPositionAsCenter;

  /// Abre o painel como bottom sheet.
  static Future<void> show(
    BuildContext context, {
    required bool isConnected,
    required List<MapProviderOption> mapOptions,
    required ValueChanged<AppSettings> onConnect,
    required VoidCallback onDisconnect,
    required ValueChanged<AppSettings> onUseCurrentPositionAsCenter,
  }) {
    final cubit = context.read<SettingsCubit>();
    return showModalBottomSheet<void>(
      context: context,
      isScrollControlled: true,
      backgroundColor: const Color(0xFF0A192F),
      shape: const RoundedRectangleBorder(borderRadius: BorderRadius.vertical(top: Radius.circular(35))),
      builder: (_) => BlocProvider.value(
        value: cubit,
        child: SettingsSheet(
          isConnected: isConnected,
          mapOptions: mapOptions,
          onConnect: onConnect,
          onDisconnect: onDisconnect,
          onUseCurrentPositionAsCenter: onUseCurrentPositionAsCenter,
        ),
      ),
    );
  }

  @override
  State<SettingsSheet> createState() => _SettingsSheetState();
}

class _SettingsSheetState extends State<SettingsSheet> {
  static const _accent = Color(0xFF64FFDA);

  late final AppSettings _saved;
  late final TextEditingController _host;
  late final TextEditingController _user;
  late final TextEditingController _pass;
  late final TextEditingController _topic;
  late final TextEditingController _radius;
  late final TextEditingController _phone;
  late final List<TextEditingController> _all;

  @override
  void initState() {
    super.initState();
    _saved = context.read<SettingsCubit>().state.settings;
    _host = TextEditingController(text: _saved.brokerHost);
    _user = TextEditingController(text: _saved.username);
    _pass = TextEditingController(text: _saved.password);
    _topic = TextEditingController(text: _saved.topic);
    _radius = TextEditingController(text: _formatRadius(_saved.radiusMeters));
    _phone = TextEditingController(text: _saved.alertPhone);
    _all = [_host, _user, _pass, _topic, _radius, _phone];
    for (final c in _all) {
      c.addListener(_refresh);
    }
  }

  static String _formatRadius(double r) => r == r.roundToDouble() ? r.toStringAsFixed(0) : r.toString();

  void _refresh() => setState(() {});

  AppSettings _draft() {
    final radius = double.tryParse(_radius.text.trim().replaceAll(',', '.'));
    return context.read<SettingsCubit>().state.settings.copyWith(
          brokerHost: _host.text.trim(),
          username: _user.text.trim(),
          password: _pass.text.trim(),
          topic: _topic.text.trim(),
          radiusMeters: (radius != null && radius > 0) ? radius : 500,
          alertPhone: _phone.text.trim(),
        );
  }

  bool get _hasPendingChanges =>
      _host.text.trim() != _saved.brokerHost ||
      _user.text.trim() != _saved.username ||
      _pass.text.trim() != _saved.password ||
      _topic.text.trim() != _saved.topic ||
      _radius.text.trim() != _formatRadius(_saved.radiusMeters) ||
      _phone.text.trim() != _saved.alertPhone;

  Future<void> _applyThen(ValueChanged<AppSettings> action) async {
    final applied = await context.read<SettingsCubit>().apply(_draft());
    if (!mounted) return;
    Navigator.pop(context);
    action(applied);
  }

  @override
  void dispose() {
    for (final c in _all) {
      c.dispose();
    }
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final pending = _hasPendingChanges;
    final canConnect = pending || !widget.isConnected;
    final connectLabel = pending
        ? 'RECONECTAR SISTEMA'
        : (widget.isConnected ? 'CONECTADO' : 'CONECTAR SISTEMA');
    final mapId = context.select((SettingsCubit c) => c.state.settings.mapProviderId);

    return Padding(
      padding: EdgeInsets.only(bottom: MediaQuery.of(context).viewInsets.bottom, left: 30, right: 30, top: 30),
      child: SingleChildScrollView(
        child: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            Container(
              width: 50,
              height: 5,
              decoration: BoxDecoration(color: Colors.white12, borderRadius: BorderRadius.circular(10)),
            ),
            const SizedBox(height: 25),
            const Text('CONFIGURAR BROKER',
                style: TextStyle(fontSize: 18, fontWeight: FontWeight.bold, color: _accent)),
            const SizedBox(height: 25),
            _field(_host, 'Endereço do broker MQTT', Icons.dns),
            _field(_user, 'Usuário', Icons.account_circle),
            _field(_pass, 'Senha', Icons.vpn_key, obscure: true),
            _field(_topic, 'Tópico de Escuta', Icons.sensors),
            _field(_radius, 'Raio de atuação (metros)', Icons.radar,
                keyboard: const TextInputType.numberWithOptions(decimal: true)),
            _field(_phone, 'Telefone de notificação (com DDI)', Icons.phone_android, keyboard: TextInputType.phone),
            _mapSelector(mapId),
            const SizedBox(height: 8),
            ElevatedButton.icon(
              style: ElevatedButton.styleFrom(
                backgroundColor: Colors.orange,
                minimumSize: const Size(double.infinity, 54),
                shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(18)),
              ),
              onPressed: () => _applyThen(widget.onUseCurrentPositionAsCenter),
              icon: const Icon(Icons.my_location, color: Colors.black),
              label: const Text('USAR POSIÇÃO ATUAL COMO CENTRO',
                  style: TextStyle(color: Colors.black, fontWeight: FontWeight.bold)),
            ),
            const SizedBox(height: 18),
            _bigButton(
              label: connectLabel,
              color: _accent,
              textColor: const Color(0xFF0A192F),
              onPressed: canConnect ? () => _applyThen(widget.onConnect) : null,
            ),
            const SizedBox(height: 14),
            _bigButton(
              label: 'DESCONECTAR',
              color: Colors.red,
              textColor: Colors.white,
              onPressed: widget.isConnected
                  ? () {
                      Navigator.pop(context);
                      widget.onDisconnect();
                    }
                  : null,
            ),
            const SizedBox(height: 40),
          ],
        ),
      ),
    );
  }

  Widget _mapSelector(String selectedId) {
    final ids = widget.mapOptions.map((o) => o.id).toSet();
    return Padding(
      padding: const EdgeInsets.only(bottom: 18),
      child: DropdownButtonFormField<String>(
        initialValue: ids.contains(selectedId) ? selectedId : null,
        dropdownColor: const Color(0xFF112240),
        decoration: _decoration('Serviço de mapa', Icons.map),
        items: [
          for (final o in widget.mapOptions) DropdownMenuItem(value: o.id, child: Text(o.label)),
        ],
        onChanged: (id) {
          if (id != null) context.read<SettingsCubit>().selectMapProvider(id);
        },
      ),
    );
  }

  Widget _bigButton({
    required String label,
    required Color color,
    required Color textColor,
    required VoidCallback? onPressed,
  }) =>
      ElevatedButton(
        style: ElevatedButton.styleFrom(
          backgroundColor: color,
          disabledBackgroundColor: color.withValues(alpha: 0.35),
          minimumSize: const Size(double.infinity, 60),
          shape: RoundedRectangleBorder(borderRadius: BorderRadius.circular(18)),
          elevation: 5,
        ),
        onPressed: onPressed,
        child: Text(label, style: TextStyle(color: textColor, fontWeight: FontWeight.bold, fontSize: 16)),
      );

  InputDecoration _decoration(String label, IconData icon) => InputDecoration(
        labelText: label,
        labelStyle: const TextStyle(color: Colors.white38, fontSize: 13),
        prefixIcon: Icon(icon, color: _accent, size: 20),
        filled: true,
        fillColor: const Color(0xFF112240),
        border: OutlineInputBorder(borderRadius: BorderRadius.circular(18), borderSide: BorderSide.none),
        focusedBorder: OutlineInputBorder(
          borderRadius: BorderRadius.circular(18),
          borderSide: const BorderSide(color: _accent, width: 1),
        ),
      );

  Widget _field(
    TextEditingController controller,
    String label,
    IconData icon, {
    bool obscure = false,
    TextInputType keyboard = TextInputType.text,
  }) =>
      Padding(
        padding: const EdgeInsets.only(bottom: 18),
        child: TextField(
          controller: controller,
          obscureText: obscure,
          keyboardType: keyboard,
          style: const TextStyle(color: Colors.white),
          decoration: _decoration(label, icon),
        ),
      );
}
