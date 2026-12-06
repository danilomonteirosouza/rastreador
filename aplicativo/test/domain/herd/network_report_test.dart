import 'package:app/app/domain/entities/network_report.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  test('a board network report is read field by field', () {
    final r = NetworkReport.tryParse('{"type":"network_status","id":"c82e","active":"4G",'
        '"summary":"4G VIVO (APN zap.vivo.com.br): connected. In use: 4G",'
        '"cellular":{"connected":true,"name":"VIVO","apn":"zap.vivo.com.br","signal_dbm":-83,"ip":"100.1.2.3"},'
        '"wifi":{"connected":false,"name":"Fazenda","signal_dbm":null},'
        '"alerts":{"sms_to":"***4051, ***3033"},"setup":{"broker":"x.hivemq.cloud"}}')!;
    expect(r.cellName, 'VIVO');
    expect(r.cellSignalDbm, -83);
    expect(r.wifiConnected, isFalse);
    expect(r.wifiSignalDbm, isNull);
    expect(r.smsTo, '***4051, ***3033');
    expect(r.broker, 'x.hivemq.cloud');
  });

  test('other messages are not network reports', () {
    expect(NetworkReport.tryParse('{"type":"ack"}'), isNull);
    expect(NetworkReport.tryParse('not json'), isNull);
  });
}
