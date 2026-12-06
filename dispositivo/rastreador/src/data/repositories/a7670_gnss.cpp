#include "a7670_gnss.h"

bool A7670Gnss::powerOn() {
  modem_.sendOk("AT+CGNSSPWR=0", 1500);
  delay(500);
  modem_.sendOk("AT+CGNSSMODE=1", 1500);
  delay(300);

  if (!modem_.sendOk("AT+CGNSSPWR=1", 2000)) {
    log_.err("No answer when turning GNSS on");
    return false;
  }

  modem_.sendOk("AT+CGNSSPWR?", 1500);
  modem_.sendOk("AT+CGNSSMODE?", 1500);
  log_.ok("GNSS enabled");
  return true;
}

bool A7670Gnss::parseInfo(const String& resp, GeoPosition& out, String& error, bool& noFix) {
  noFix = false;
  int idx = resp.indexOf("+CGNSSINFO:");
  if (idx < 0) {
    error = "GNSS answer without the +CGNSSINFO marker";
    return false;
  }

  int lineEnd = resp.indexOf('\n', idx);
  String line = (lineEnd > idx) ? resp.substring(idx, lineEnd) : resp.substring(idx);
  line.replace("\r", "");
  line.trim();

  String payload = line;
  payload.replace("+CGNSSINFO:", "");
  payload.trim();
  if (payload.length() == 0) {
    error = "GNSS without a useful payload";
    noFix = true;
    return false;
  }

  String fields[20];
  int fieldCount = 0;
  int start = 0;
  for (int i = 0; i <= (int)payload.length(); i++) {
    if (i == (int)payload.length() || payload.charAt(i) == ',') {
      if (fieldCount < 20) fields[fieldCount++] = payload.substring(start, i);
      start = i + 1;
    }
  }

  if (fieldCount < 9) {
    error = "Not enough GNSS fields";
    return false;
  }

  const String& latRaw = fields[5];
  const String& latHem = fields[6];
  const String& lonRaw = fields[7];
  const String& lonHem = fields[8];

  if (latRaw.length() == 0 || latHem.length() == 0 || lonRaw.length() == 0 || lonHem.length() == 0) {
    error = "GNSS on, but no valid coordinates yet";
    noFix = true;
    return false;
  }

  double lat = latRaw.toDouble();
  double lon = lonRaw.toDouble();
  if (latHem == "S") lat = -lat;
  if (lonHem == "W") lon = -lon;

  if (lat == 0.0 && lon == 0.0) {
    error = "GNSS returned zero coordinates";
    noFix = true;
    return false;
  }

  out.latitude = lat;
  out.longitude = lon;
  return true;
}

bool A7670Gnss::read(GeoPosition& out) {
  String resp;
  if (!modem_.sendOk("AT+CGNSSINFO", 2500, &resp)) {
    log_.err("No answer from GNSS");
    return false;
  }

  String error;
  bool noFix = false;
  if (parseInfo(resp, out, error, noFix)) return true;
  if (noFix) log_.warn(error);
  else log_.err(error);
  return false;
}
