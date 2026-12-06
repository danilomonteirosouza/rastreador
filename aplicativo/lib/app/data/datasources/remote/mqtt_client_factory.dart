import 'package:mqtt_client/mqtt_server_client.dart';

/// Builds the MQTT (TLS) client – injectable for tests.
typedef MqttClientFactory = MqttServerClient Function(String host, String clientId, int port);

MqttServerClient defaultMqttClientFactory(String host, String clientId, int port) =>
    MqttServerClient.withPort(host, clientId, port);
