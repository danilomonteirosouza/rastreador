/// Regras de validação dos formulários (puras e testáveis).
abstract final class AuthValidators {
  static final RegExp _email = RegExp(r'^[\w.+-]+@[\w-]+(\.[\w-]+)+$');

  static String? name(String value) {
    final v = value.trim();
    if (v.isEmpty) return 'Informe seu nome';
    if (v.length < 3) return 'Nome muito curto';
    return null;
  }

  static String? email(String value) {
    final v = value.trim();
    if (v.isEmpty) return 'Informe seu e-mail';
    if (!_email.hasMatch(v)) return 'E-mail inválido';
    return null;
  }

  /// Senha: mínimo 8 caracteres, com letras e números.
  static String? password(String value) {
    if (value.isEmpty) return 'Informe uma senha';
    if (value.length < 8) return 'Use pelo menos 8 caracteres';
    if (!RegExp(r'[A-Za-z]').hasMatch(value) || !RegExp(r'\d').hasMatch(value)) {
      return 'Combine letras e números';
    }
    return null;
  }

  static String? confirmation(String password, String confirmation) =>
      password == confirmation ? null : 'As senhas não coincidem';

  /// Força da senha de 0 a 1 (para o indicador animado).
  static double strength(String value) {
    var score = 0.0;
    if (value.length >= 8) score += 0.25;
    if (value.length >= 12) score += 0.15;
    if (RegExp(r'[a-z]').hasMatch(value) && RegExp(r'[A-Z]').hasMatch(value)) score += 0.2;
    if (RegExp(r'\d').hasMatch(value)) score += 0.2;
    if (RegExp(r'[^\w\s]').hasMatch(value)) score += 0.2;
    return score.clamp(0, 1).toDouble();
  }
}
