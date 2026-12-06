import 'package:flutter/material.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';

/// App name painted with the brand gradient.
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
