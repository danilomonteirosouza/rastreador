// Proves that screens are independent.
//
// For every folder in lib/app/presentation/pages/, a copy of the project is
// made with that screen removed (its folder, its line in the module list of
// presentation/di/injection.dart and its tests). The copy must still pass
// `flutter analyze lib test` and `flutter test`.
//
// Usage (from aplicativo/):  dart run tool/check_page_removal.dart
// ignore_for_file: avoid_print
import 'dart:io';

Future<void> main() async {
  final root = Directory.current;
  final pagesDir = Directory('${root.path}/lib/app/presentation/pages');
  final pages = pagesDir.listSync().whereType<Directory>().map((d) => _name(d.path)).toList()..sort();
  final flutter = Platform.isWindows ? 'flutter.bat' : 'flutter';
  var failures = 0;

  for (final page in pages) {
    final copy = await Directory.systemTemp.createTemp('bovitrace_without_${page}_');
    stdout.write('Removing "$page"... ');
    await _copyProject(root, copy);

    // 1) screen folder
    Directory('${copy.path}/lib/app/presentation/pages/$page').deleteSync(recursive: true);

    // 2) its import and its line in the module list
    final injection = File('${copy.path}/lib/app/presentation/di/injection.dart');
    final lines = injection.readAsLinesSync().where((l) {
      if (l.contains("presentation/pages/$page/")) return false;
      return !RegExp(r'^\s+' + _pascal(page) + r'Module\(\),\s*$').hasMatch(l);
    });
    injection.writeAsStringSync('${lines.join('\n')}\n');

    // 3) tests that exercise the removed screen
    for (final f in Directory('${copy.path}/test').listSync(recursive: true).whereType<File>()) {
      if (f.path.endsWith('.dart') && f.readAsStringSync().contains('presentation/pages/$page/')) f.deleteSync();
    }

    final analyze = await Process.run(flutter, ['analyze', 'lib', 'test'], workingDirectory: copy.path, runInShell: true);
    final tests = await Process.run(flutter, ['test'], workingDirectory: copy.path, runInShell: true);
    final ok = analyze.exitCode == 0 && tests.exitCode == 0;
    print(ok ? 'OK (app compiles, tests pass)' : 'FAILED');
    if (!ok) {
      failures++;
      print(analyze.stdout);
      print(tests.stdout);
    }
    copy.deleteSync(recursive: true);
  }

  print(failures == 0 ? '\nAll ${pages.length} screens are independent.' : '\n$failures screen(s) failed.');
  exit(failures == 0 ? 0 : 1);
}

String _name(String path) => path.replaceAll(r'\', '/').split('/').last;

String _pascal(String s) => s.split('_').map((p) => p[0].toUpperCase() + p.substring(1)).join();

Future<void> _copyProject(Directory from, Directory to) async {
  const skip = {'build', '.dart_tool', '.idea', 'android', 'ios', 'linux', 'macos', 'windows', 'web'};
  for (final entity in from.listSync()) {
    final name = _name(entity.path);
    if (skip.contains(name)) continue;
    if (entity is Directory) {
      await _copyDir(entity, Directory('${to.path}/$name'));
    } else if (entity is File) {
      entity.copySync('${to.path}/$name');
    }
  }
  // Pub metadata so the copy resolves packages without network access.
  await _copyDir(Directory('${from.path}/.dart_tool'), Directory('${to.path}/.dart_tool'), onlyPackageConfig: true);
}

Future<void> _copyDir(Directory from, Directory to, {bool onlyPackageConfig = false}) async {
  to.createSync(recursive: true);
  for (final entity in from.listSync()) {
    final name = _name(entity.path);
    if (onlyPackageConfig && !name.startsWith('package_config')) continue;
    if (entity is Directory) {
      await _copyDir(entity, Directory('${to.path}/$name'));
    } else if (entity is File) {
      entity.copySync('${to.path}/$name');
    }
  }
}
