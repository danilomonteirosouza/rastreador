import 'package:flutter/material.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';

/// Section header with a highlighted icon and optional subtitle.
class SectionHeader extends StatelessWidget {
  const SectionHeader({super.key, required this.title, required this.icon, this.subtitle, this.trailing});

  final String title;
  final IconData icon;
  final String? subtitle;
  final Widget? trailing;

  @override
  Widget build(BuildContext context) {
    return Row(
      children: [
        Container(
          width: 38,
          height: 38,
          decoration: BoxDecoration(
            gradient: BoviColors.brandGradient,
            borderRadius: BorderRadius.circular(12),
          ),
          child: Icon(icon, color: BoviColors.background, size: 20),
        ),
        const SizedBox(width: BoviSpace.md),
        Expanded(
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              Text(title, style: Theme.of(context).textTheme.titleMedium),
              if (subtitle != null)
                Text(subtitle!, style: const TextStyle(color: BoviColors.textSecondary, fontSize: 12.5)),
            ],
          ),
        ),
        if (trailing != null) trailing!,
      ],
    );
  }
}
