import 'package:flutter/material.dart';
import 'package:app/app/presentation/shared/theme/tokens.dart';

/// Modern text field: filled, with icon, animated focus glow, show/hide
/// password toggle and animated error message.
class BoviTextField extends StatefulWidget {
  const BoviTextField({
    super.key,
    required this.controller,
    required this.label,
    required this.icon,
    this.obscure = false,
    this.keyboardType = TextInputType.text,
    this.textInputAction = TextInputAction.next,
    this.errorText,
    this.hint,
    this.onSubmitted,
    this.autofillHints,
    this.onChanged,
    this.enabled = true,
  });

  final TextEditingController controller;
  final String label;
  final IconData icon;
  final bool obscure;
  final TextInputType keyboardType;
  final TextInputAction textInputAction;
  final String? errorText;
  final String? hint;
  final ValueChanged<String>? onSubmitted;
  final ValueChanged<String>? onChanged;
  final Iterable<String>? autofillHints;

  /// `false` makes the field read-only (dimmed).
  final bool enabled;

  @override
  State<BoviTextField> createState() => _BoviTextFieldState();
}

class _BoviTextFieldState extends State<BoviTextField> {
  final FocusNode _focus = FocusNode();
  late bool _hidden = widget.obscure;

  @override
  void initState() {
    super.initState();
    _focus.addListener(() => setState(() {}));
  }

  @override
  void dispose() {
    _focus.dispose();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final focused = _focus.hasFocus;
    final hasError = widget.errorText != null;
    final accent = hasError ? BoviColors.danger : BoviColors.mint;

    return AnimatedOpacity(
      duration: BoviMotion.medium,
      opacity: widget.enabled ? 1 : 0.5,
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          AnimatedContainer(
            duration: BoviMotion.medium,
            curve: BoviMotion.emphasized,
            decoration: BoxDecoration(
              color: BoviColors.surfaceHigh.withValues(
                alpha: focused ? 0.95 : 0.7,
              ),
              borderRadius: BorderRadius.circular(BoviRadius.md),
              border: Border.all(
                color: focused || hasError
                    ? accent.withValues(alpha: 0.9)
                    : BoviColors.glassBorder,
                width: focused ? 1.6 : 1,
              ),
              boxShadow: focused
                  ? [
                      BoxShadow(
                        color: accent.withValues(alpha: 0.18),
                        blurRadius: 18,
                        spreadRadius: 1,
                      ),
                    ]
                  : const [],
            ),
            child: TextField(
              controller: widget.controller,
              focusNode: _focus,
              enabled: widget.enabled,
              obscureText: _hidden,
              keyboardType: widget.keyboardType,
              textInputAction: widget.textInputAction,
              onSubmitted: widget.onSubmitted,
              onChanged: widget.onChanged,
              autofillHints: widget.autofillHints,
              style: const TextStyle(
                color: BoviColors.textPrimary,
                fontWeight: FontWeight.w500,
              ),
              cursorColor: BoviColors.mint,
              decoration: InputDecoration(
                labelText: widget.label,
                hintText: widget.hint,
                hintStyle: const TextStyle(color: BoviColors.textMuted),
                labelStyle: TextStyle(
                  color: focused ? accent : BoviColors.textSecondary,
                ),
                floatingLabelStyle: TextStyle(
                  color: accent,
                  fontWeight: FontWeight.w600,
                ),
                prefixIcon: AnimatedSwitcher(
                  duration: BoviMotion.fast,
                  child: Icon(
                    widget.icon,
                    key: ValueKey(focused),
                    color: focused ? accent : BoviColors.textSecondary,
                  ),
                ),
                suffixIcon: widget.obscure
                    ? IconButton(
                        icon: Icon(
                          _hidden
                              ? Icons.visibility_rounded
                              : Icons.visibility_off_rounded,
                          color: BoviColors.textSecondary,
                        ),
                        onPressed: () => setState(() => _hidden = !_hidden),
                      )
                    : null,
                border: InputBorder.none,
                contentPadding: const EdgeInsets.symmetric(
                  horizontal: BoviSpace.lg,
                  vertical: BoviSpace.lg,
                ),
              ),
            ),
          ),
          AnimatedSize(
            duration: BoviMotion.medium,
            curve: BoviMotion.emphasized,
            child: hasError
                ? Padding(
                    padding: const EdgeInsets.only(
                      top: BoviSpace.xs + 2,
                      left: BoviSpace.sm,
                    ),
                    child: Text(
                      widget.errorText!,
                      style: const TextStyle(
                        color: BoviColors.danger,
                        fontSize: 12,
                        fontWeight: FontWeight.w500,
                      ),
                    ),
                  )
                : const SizedBox(width: double.infinity),
          ),
        ],
      ),
    );
  }
}
