import 'package:app/app/presentation/shared/animations/bovi_lottie.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';
import 'package:flutter/material.dart';
import 'package:flutter_animate/flutter_animate.dart';

/// Full-screen success animation; completes when the Lottie finishes.
Future<void> showSuccessOverlay(BuildContext context, {required String message}) => showGeneralDialog<void>(
      context: context,
      barrierDismissible: false,
      barrierColor: BoviColors.background.withValues(alpha: 0.85),
      transitionDuration: BoviMotion.medium,
      pageBuilder: (dialogContext, _, __) => Center(
        child: Column(
          mainAxisSize: MainAxisSize.min,
          children: [
            BoviLottie(
              BoviAnimation.success,
              size: 180,
              repeat: false,
              onCompleted: () => Future.delayed(const Duration(milliseconds: 450), () {
                if (dialogContext.mounted) Navigator.of(dialogContext).pop();
              }),
            ),
            const SizedBox(height: BoviSpace.md),
            Text(message, style: Theme.of(dialogContext).textTheme.headlineSmall)
                .animate()
                .fadeIn(delay: 500.ms)
                .slideY(begin: 0.4),
          ],
        ),
      ),
    );
