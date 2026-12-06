/// Turns an alert text into a single plain-ASCII SMS of up to 160 characters.
abstract final class SmsText {
  static const maxLength = 160;

  static const _accents = {
    'á': 'a', 'à': 'a', 'â': 'a', 'ã': 'a', 'ä': 'a', 'é': 'e', 'ê': 'e', 'è': 'e', 'í': 'i', 'ì': 'i',
    'ó': 'o', 'ô': 'o', 'õ': 'o', 'ò': 'o', 'ú': 'u', 'ù': 'u', 'ü': 'u', 'ç': 'c',
    'Á': 'A', 'À': 'A', 'Â': 'A', 'Ã': 'A', 'É': 'E', 'Ê': 'E', 'Í': 'I', 'Ó': 'O', 'Ô': 'O', 'Õ': 'O',
    'Ú': 'U', 'Ç': 'C',
  };

  /// Shorter labels so the alert fits one SMS.
  static const _shorter = {
    'o tópico ': '',
    'Localização atual: ': 'Pos: ',
    'Última localização recebida: ': 'Ultima pos: ',
    'Centro da área: ': 'Centro: ',
    'Distância do centro: ': 'Dist: ',
    'Raio configurado: ': 'Raio: ',
    'latitude: ': '',
    'longitude: ': '',
  };

  static String compact(String text) {
    var out = text;
    _shorter.forEach((from, to) => out = out.replaceAll(from, to));
    out = out.split('').map((c) => _accents[c] ?? c).join();
    out = out.replaceAll(RegExp(r'\s*\n\s*'), ' | ').replaceAll(RegExp(r'[^\x20-\x7E]'), '');
    out = out.replaceAll(RegExp(r' {2,}'), ' ').trim();
    return out.length <= maxLength ? out : out.substring(0, maxLength);
  }
}
