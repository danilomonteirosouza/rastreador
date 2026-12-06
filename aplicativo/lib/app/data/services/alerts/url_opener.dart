import 'package:url_launcher/url_launcher.dart';

/// Opens an external URL (injectable for tests).
typedef UrlOpener = Future<bool> Function(Uri uri);

Future<bool> openExternalUrl(Uri uri) => launchUrl(uri, mode: LaunchMode.externalApplication);
