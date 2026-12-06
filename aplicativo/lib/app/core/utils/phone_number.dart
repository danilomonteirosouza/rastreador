/// Phone number helpers shared by the alert services.
abstract final class PhoneNumber {
  /// Keeps digits only (e.g. `+55 (81) 99999-0000` → `5581999990000`).
  static String digits(String phone) => phone.replaceAll(RegExp(r'[^0-9]'), '');

  /// International format with a leading `+` (e.g. `+5581999990000`), or an
  /// empty string when there are no digits.
  static String international(String phone) {
    final d = digits(phone);
    return d.isEmpty ? '' : '+$d';
  }
}
