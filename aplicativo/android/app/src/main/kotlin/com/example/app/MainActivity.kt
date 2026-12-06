package com.example.app

import android.Manifest
import android.app.Activity
import android.app.PendingIntent
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.pm.PackageManager
import android.os.Build
import android.os.Handler
import android.os.Looper
import android.telephony.SmsManager
import io.flutter.embedding.android.FlutterActivity
import io.flutter.embedding.engine.FlutterEngine
import io.flutter.plugin.common.MethodCall
import io.flutter.plugin.common.MethodChannel

/**
 * Hosts the Flutter app and the "bovitrace/sms" channel, which sends alert
 * SMS through the phone's own SIM (SmsManager). The SEND_SMS permission is
 * requested the first time; the result reports whether every part was sent.
 */
class MainActivity : FlutterActivity() {
    private val channelName = "bovitrace/sms"
    private val permissionRequest = 7301
    private val sentAction = "com.example.app.SMS_SENT"
    private val timeoutMs = 30_000L

    private var pendingCall: MethodCall? = null
    private var pendingResult: MethodChannel.Result? = null

    override fun configureFlutterEngine(flutterEngine: FlutterEngine) {
        super.configureFlutterEngine(flutterEngine)
        MethodChannel(flutterEngine.dartExecutor.binaryMessenger, channelName).setMethodCallHandler { call, result ->
            if (call.method != "send") {
                result.notImplemented()
                return@setMethodCallHandler
            }
            if (!packageManager.hasSystemFeature(PackageManager.FEATURE_TELEPHONY)) {
                result.error("unavailable", "Device without telephony", null)
                return@setMethodCallHandler
            }
            if (checkSelfPermission(Manifest.permission.SEND_SMS) == PackageManager.PERMISSION_GRANTED) {
                sendSms(call, result)
            } else if (pendingResult != null) {
                result.error("failed", "Permission request already in progress", null)
            } else {
                pendingCall = call
                pendingResult = result
                requestPermissions(arrayOf(Manifest.permission.SEND_SMS), permissionRequest)
            }
        }
    }

    override fun onRequestPermissionsResult(requestCode: Int, permissions: Array<out String>, grantResults: IntArray) {
        super.onRequestPermissionsResult(requestCode, permissions, grantResults)
        if (requestCode != permissionRequest) return
        val call = pendingCall
        val result = pendingResult
        pendingCall = null
        pendingResult = null
        if (call == null || result == null) return
        if (grantResults.isNotEmpty() && grantResults[0] == PackageManager.PERMISSION_GRANTED) {
            sendSms(call, result)
        } else {
            result.error("permission_denied", "SEND_SMS permission denied", null)
        }
    }

    private fun smsManager(): SmsManager =
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) getSystemService(SmsManager::class.java)
        else @Suppress("DEPRECATION") SmsManager.getDefault()

    private fun sendSms(call: MethodCall, result: MethodChannel.Result) {
        val phone = call.argument<String>("phone").orEmpty()
        val message = call.argument<String>("message").orEmpty()
        if (phone.isBlank() || message.isBlank()) {
            result.error("failed", "Empty phone or message", null)
            return
        }

        val manager = smsManager()
        val parts = manager.divideMessage(message)
        val handler = Handler(Looper.getMainLooper())
        var pending = parts.size
        var failed = false
        var finished = false
        var receiver: BroadcastReceiver? = null

        fun finish(ok: Boolean, detail: String) {
            if (finished) return
            finished = true
            handler.removeCallbacksAndMessages(null)
            receiver?.let { runCatching { unregisterReceiver(it) } }
            if (ok) result.success(null) else result.error("failed", detail, null)
        }

        receiver = object : BroadcastReceiver() {
            override fun onReceive(context: Context?, intent: Intent?) {
                if (resultCode != Activity.RESULT_OK) failed = true
                pending--
                if (pending <= 0) finish(!failed, "SMS not sent (code $resultCode)")
            }
        }
        val filter = IntentFilter(sentAction)
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            registerReceiver(receiver, filter, Context.RECEIVER_NOT_EXPORTED)
        } else {
            @Suppress("UnspecifiedRegisterReceiverFlag")
            registerReceiver(receiver, filter)
        }
        handler.postDelayed({ finish(false, "No delivery report within ${timeoutMs / 1000} s") }, timeoutMs)

        val sentIntents = ArrayList<PendingIntent>()
        for (i in parts.indices) {
            val intent = Intent(sentAction).setPackage(packageName)
            sentIntents.add(PendingIntent.getBroadcast(this, i, intent, PendingIntent.FLAG_IMMUTABLE))
        }
        try {
            manager.sendMultipartTextMessage(phone, null, parts, sentIntents, null)
        } catch (e: Exception) {
            finish(false, e.message ?: "SmsManager error")
        }
    }
}
