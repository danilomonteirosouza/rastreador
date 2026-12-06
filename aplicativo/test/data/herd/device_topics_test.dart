import 'dart:convert';

import 'package:app/app/data/models/herd_json.dart';
import 'package:app/app/data/repositories/mqtt_herd_registry.dart';
import 'package:app/app/data/repositories/mqtt_telemetry_repository.dart';
import 'package:app/app/domain/entities/device_message.dart';
import 'package:app/app/domain/entities/geo_point.dart';
import 'package:app/app/domain/entities/herd.dart';
import 'package:app/app/domain/repositories/herd_registry.dart';
import 'package:app/app/domain/services/position_parser.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  final at = DateTime(2026, 12, 6);
  DeviceMessage? parse(String topic, String raw) =>
      MqttTelemetryRepository.parseDeviceMessage('rastreador', topic, raw, at, CompositePositionParser.standard());

  test('each channel of a board becomes a typed message', () {
    expect((parse('rastreador/c82e/info', '{"id":"c82e","model":"T-Call","fw":"4.0.0"}')! as DeviceInfoReceived).info.firmware, '4.0.0');
    expect((parse('rastreador/c82e/status', '{"online":false}')! as DeviceStatusReceived).online, isFalse);
    expect((parse('rastreador/c82e/pos', '{"lat":-7.58,"lng":-35.05}')! as DevicePositionReceived).position, const GeoPoint(-7.58, -35.05));
    expect((parse('rastreador/c82e/ack', '{"type":"ack","cmd":"ligarSirene","status":"ok","detail":"Sirene on"}')! as DeviceAckReceived).ack.command,
        'ligarSirene');
    expect(parse('rastreador/c82e/pos', ''), isNull, reason: 'cleared retained message');
    expect(parse('outro/c82e/pos', '{"lat":1,"lng":1}'), isNull);
    expect(parse('rastreador/_registro/animais', '{}'), isNull);
  });

  test('the port map lists free, used and reserved GPIOs', () {
    final m = parse('rastreador/c82e/ports',
        '{"free":[18,19],"used":[{"pin":32,"name":"Sirene","on":true,"low":false,"on_cmd":"ligarSirene","off_cmd":"desligarSirene","pulse_s":5}],"reserved":[{"pin":26,"use":"modem TX"}]}')!
        as DevicePortsReceived;
    expect(m.ports.free, [18, 19]);
    expect(m.ports.used.single.on, isTrue);
    expect(m.ports.used.single.spec.pulseSeconds, 5);
    expect(m.ports.reserved[26], 'modem TX');
  });

  test('shared register records round-trip through JSON', () {
    final t = Tracker(id: 'c82e', name: 'Mimosa', colorIndex: 2, areaId: 'p1', teamId: 'e1', createdAt: DateTime(2026, 12, 6));
    expect(HerdJson.trackerFrom(jsonDecode(jsonEncode(HerdJson.tracker(t))) as Map<String, dynamic>), t);
    final change = MqttHerdRegistry.decode(RegistryRecord('animais', 'c82e', jsonEncode(HerdJson.tracker(t))));
    expect((change! as TrackerChanged).tracker, t);
    expect((MqttHerdRegistry.decode(const RegistryRecord('equipes', 'e1', ''))! as TeamChanged).team, isNull, reason: 'removed');
  });
}
