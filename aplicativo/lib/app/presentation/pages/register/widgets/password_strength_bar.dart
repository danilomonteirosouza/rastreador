import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:flutter/material.dart';

/// Animated password strength meter.
class PasswordStrengthBar extends StatelessWidget {
  const PasswordStrengthBar({super.key, required this.value, required this.visible});

  final double value;
  final bool visible;

  Color get _color => value < 0.45 ? BoviColors.danger : (value < 0.7 ? BoviColors.warning : BoviColors.success);
  String get _label => !visible ? '' : (value < 0.45 ? 'Fraca' : (value < 0.7 ? 'Média' : 'Forte'));

  @override
  Widget build(BuildContext context) {
    return Row(
      children: [
        Expanded(
          child: ClipRRect(
            borderRadius: BorderRadius.circular(8),
            child: TweenAnimationBuilder<double>(
              tween: Tween(end: value),
              duration: BoviMotion.medium,
              curve: BoviMotion.emphasized,
              builder: (_, v, __) =>
                  LinearProgressIndicator(value: v, minHeight: 6, backgroundColor: BoviColors.surfaceHigh, color: _color),
            ),
          ),
        ),
        const SizedBox(width: BoviSpace.md),
        AnimatedSwitcher(
          duration: BoviMotion.fast,
          child: Text(_label,
              key: ValueKey(_label), style: TextStyle(color: _color, fontSize: 12, fontWeight: FontWeight.w700)),
        ),
      ],
    );
  }
}
