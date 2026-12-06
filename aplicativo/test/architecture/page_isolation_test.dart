import 'dart:io';

import 'package:flutter_test/flutter_test.dart';

/// Screens are independent: no page imports another page, and only the
/// global injection knows the page modules.
void main() {
  final pagesDir = Directory('lib/app/presentation/pages');
  final pages = pagesDir.listSync().whereType<Directory>().map((d) => d.path.replaceAll(r'\', '/').split('/').last).toList();
  final allFiles =
      Directory('lib').listSync(recursive: true).whereType<File>().where((f) => f.path.endsWith('.dart')).toList();
  String rel(File f) => f.path.replaceAll(r'\', '/').split('lib/').last;
  Iterable<String> imports(File f) =>
      RegExp(r"^import\s+'([^']+)'", multiLine: true).allMatches(f.readAsStringSync()).map((m) => m.group(1)!);

  test('there are screens to check', () => expect(pages, isNotEmpty));

  for (final page in pages) {
    test('page "$page" imports no other page', () {
      for (final f in allFiles.where((f) => rel(f).startsWith('app/presentation/pages/$page/'))) {
        for (final i in imports(f)) {
          final other = RegExp(r'presentation/pages/(\w+)/').firstMatch(i)?.group(1);
          expect(other == null || other == page, isTrue, reason: '${rel(f)} imports $i');
        }
      }
    });

    test('only the global injection references page "$page"', () {
      for (final f in allFiles.where((f) =>
          !rel(f).startsWith('app/presentation/pages/$page/') && rel(f) != 'app/presentation/di/injection.dart')) {
        for (final i in imports(f)) {
          expect(i, isNot(contains('presentation/pages/$page/')), reason: '${rel(f)} imports $i');
        }
      }
    });
  }

  test('controllers use use cases or app services, never repositories or data sources', () {
    for (final f in allFiles.where((f) => rel(f).endsWith('_controller.dart'))) {
      for (final i in imports(f)) {
        expect(i, isNot(matches(r'domain/repositories/|app/app/data/|mqtt_client|sqflite|shared_preferences')),
            reason: '${rel(f)} imports $i');
      }
    }
  });
}
