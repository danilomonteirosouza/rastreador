import 'dart:io';

import 'package:flutter_test/flutter_test.dart';

/// Clean Architecture dependency rule, checked on every `import`.
void main() {
  final files = Directory('lib/app').listSync(recursive: true).whereType<File>().where((f) => f.path.endsWith('.dart'));
  String rel(File f) => f.path.replaceAll(r'\', '/').split('lib/app/').last;
  Iterable<String> imports(File f) =>
      RegExp(r"^import\s+'([^']+)'", multiLine: true).allMatches(f.readAsStringSync()).map((m) => m.group(1)!);

  test('core does not depend on domain, data or presentation', () {
    for (final f in files.where((f) => rel(f).startsWith('core/'))) {
      for (final i in imports(f)) {
        expect(i, isNot(matches(r'app/app/(domain|data|presentation)/')), reason: '${rel(f)} imports $i');
      }
    }
  });

  test('domain depends only on core (without Flutter) and pure Dart packages', () {
    for (final f in files.where((f) => rel(f).startsWith('domain/'))) {
      for (final i in imports(f)) {
        expect(i, isNot(matches(r'app/app/(data|presentation)/|app/app/core/modules/|package:flutter')),
            reason: '${rel(f)} imports $i');
      }
    }
  });

  test('data does not depend on presentation', () {
    for (final f in files.where((f) => rel(f).startsWith('data/'))) {
      for (final i in imports(f)) {
        expect(i, isNot(contains('app/app/presentation/')), reason: '${rel(f)} imports $i');
      }
    }
  });

  test('presentation reaches data only through the global injection', () {
    for (final f in files.where((f) => rel(f).startsWith('presentation/') && !rel(f).startsWith('presentation/di/'))) {
      for (final i in imports(f)) {
        expect(i, isNot(contains('app/app/data/')), reason: '${rel(f)} imports $i');
      }
    }
  });
}
