import 'package:flutter/material.dart';

import '../tokens.dart';

/// Nome do aplicativo com gradiente da marca.
class BrandMark extends StatelessWidget {
  const BrandMark({super.key, this.size = 40});

  final double size;

  @override
  Widget build(BuildContext context) {
    return ShaderMask(
      blendMode: BlendMode.srcIn,
      shaderCallback: (bounds) => BoviColors.brandGradient.createShader(bounds),
      child: Text(
        'BoviTrace',
        style: TextStyle(fontSize: size, fontWeight: FontWeight.w900, letterSpacing: -1.2, height: 1),
      ),
    );
  }
}
