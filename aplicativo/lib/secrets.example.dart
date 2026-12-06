// Copy this file to "secrets.dart" (not versioned) and fill in your credentials.
const String kMqttHost = 'YOUR_CLUSTER.s2.eu.hivemq.cloud';
const String kMqttUser = 'YOUR_USER';
const String kMqttPassword = 'YOUR_MQTT_PASSWORD';

// ---------------------------------------------------------------- alert services
// Leave empty to keep the service disabled in Settings > Alertas.

// Telegram bot token (create the bot with @BotFather).
const String kTelegramBotToken = '';

// Official WhatsApp Cloud API (Meta). Paid per message; requires a Meta
// Business account, a dedicated number and an approved template whose body
// has one variable ({{1}}) that receives the alert text.
const String kWhatsAppCloudToken = '';
const String kWhatsAppCloudPhoneNumberId = '';
const String kWhatsAppCloudTemplate = '';
const String kWhatsAppCloudLanguage = 'pt_BR';
