import 'dart:convert';

import 'package:app/app/domain/entities/geofence.dart';
import 'package:equatable/equatable.dart';

/// Alert settings handed to the device (retained on `<topic>/config`): the SMS
/// recipient and the geofence. The device keeps them only in memory.
class DeviceConfig extends Equatable {
  const DeviceConfig({this.smsTo = '', this.fence});

  /// Recipient digits (country + area code), or empty when the device must not send SMS.
  final String smsTo;
  final Geofence? fence;

  String toJson() => jsonEncode({
        'sms_to': smsTo,
        'fence': fence == null
            ? null
            : {
                'lat': fence!.center.latitude,
                'lng': fence!.center.longitude,
                'radius_m': fence!.radiusMeters.round(),
              },
      });

  @override
  List<Object?> get props => [smsTo, fence];
}
