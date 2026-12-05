import 'dart:io';

import 'package:bovitrace_ui/bovitrace_ui.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:lottie/lottie.dart';

void main() {
  for (final animation in BoviAnimation.values) {
    test('animação ${animation.name} é um Lottie válido', () async {
      final bytes = await File('assets/lottie/${animation.file}').readAsBytes();
      final composition = await LottieComposition.fromBytes(bytes);
      expect(composition.duration.inMilliseconds, greaterThan(500));
      expect(composition.layers, isNotEmpty);
      expect(composition.bounds.width, greaterThan(0));
    });
  }

  test('paleta com contraste entre texto e fundo', () {
    // luminância relativa (WCAG): texto principal claro sobre fundo escuro
    expect(BoviColors.textPrimary.computeLuminance(), greaterThan(0.8));
    expect(BoviColors.background.computeLuminance(), lessThan(0.02));
  });
}
