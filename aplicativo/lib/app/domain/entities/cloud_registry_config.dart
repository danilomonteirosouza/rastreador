import 'package:app/app/domain/entities/server_presets.dart';

/// Where the cloud register lives (Ajustes → Servidor → "Nuvem").
class CloudRegistryConfig {
  const CloudRegistryConfig({required this.baseUrl, this.token = '', this.provider = CloudProvider.api});
  final String baseUrl;
  final String token;
  final CloudProvider provider;
  bool get isComplete => Uri.tryParse(baseUrl)?.hasScheme == true;
  String get base => baseUrl.trim().replaceAll(RegExp(r'/+$'), '');
}
