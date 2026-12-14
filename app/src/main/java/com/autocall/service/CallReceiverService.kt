package com.autocall.service

import android.Manifest
import android.app.*
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.pm.PackageManager
import android.graphics.PixelFormat
import android.net.Uri
import android.os.Handler
import android.os.IBinder
import android.os.Looper
import android.os.PowerManager
import android.os.Process
import android.provider.Settings
import android.os.Build
import android.telecom.TelecomManager
import android.telephony.TelephonyManager
import android.view.Gravity
import android.view.MotionEvent
import android.view.View
import android.view.WindowManager
import android.widget.Toast
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat
import com.autocall.util.DoxApiClient
import com.autocall.util.DoxResponse
import com.autocall.util.DoxResult
import com.autocall.util.NotificationHelper
import com.autocall.util.TelegramSender
import com.autocall.util.NtfyRepository
import com.autocall.util.Prefs
import okhttp3.Call
import android.animation.ObjectAnimator
import android.graphics.Color
import android.graphics.drawable.GradientDrawable
import android.widget.FrameLayout
import android.widget.LinearLayout
import android.widget.ScrollView
import android.widget.TextView
import android.view.ScaleGestureDetector
import kotlin.math.abs

class CallReceiverService : Service() {

    private var sseCall: Call? = null
    private var code: String? = null
    private val mainHandler = Handler(Looper.getMainLooper())
    private var reconnectDelay = 3_000L
    private var wakeLock: PowerManager.WakeLock? = null
    private var dummyOverlay: View? = null

    // DOX overlay (mostrado en Device B al recibir un número)
    private var doxView: View? = null
    private var doxParams: WindowManager.LayoutParams? = null
    private var doxWm: WindowManager? = null
    // DOX mini-pill (estado minimizado)
    private var doxMiniView: View? = null
    private var doxMiniParams: WindowManager.LayoutParams? = null
    private var doxFullCard: LinearLayout? = null
    private var doxFullLp: WindowManager.LayoutParams? = null
    private var doxPhoneNumber: String = ""

    // ── Seguimiento de duración ──
    private var lastCalledNumber    = ""
    private var lastCalledCode      = ""
    private var wasOffhook          = false
    private var outgoingCallPending = false   // true desde launchCall hasta OFFHOOK o IDLE

    // Capturados en OFFHOOK para identificar exactamente qué llamada se descolgó.
    // lastCalledNumber puede cambiar si llega una nueva llamada durante la conversación.
    private var offhookNum     = ""
    private var offhookCode    = ""
    private var offhookStartMs = 0L

    // Momento exacto en que se descuelga (OFFHOOK). Junto con idleMs da la duración
    // real de la conversación sin depender del CallLog.
    private var answerMs = 0L

    private var pollStartMs    = 0L
    private var pollRunnable: Runnable? = null

    // Claves "$número|$startMs" de llamadas ya registradas — evita doble log.
    private val loggedCallKeys = mutableSetOf<String>()

    private data class CallLogEntry(val duration: Long, val isVoicemail: Boolean)

    private val phoneStateReceiver = object : BroadcastReceiver() {
        override fun onReceive(ctx: Context, intent: Intent) {
            val state = intent.getStringExtra(TelephonyManager.EXTRA_STATE) ?: return
            when (state) {
                TelephonyManager.EXTRA_STATE_OFFHOOK -> {
                    outgoingCallPending = false
                    wasOffhook = true
                    offhookNum     = lastCalledNumber
                    offhookCode    = lastCalledCode
                    offhookStartMs = pollStartMs
                    answerMs       = System.currentTimeMillis()
                    Prefs.saveCallInProgress(this@CallReceiverService, offhookNum, offhookCode, answerMs)
                }
                TelephonyManager.EXTRA_STATE_IDLE -> {
                    if (!wasOffhook) {
                        if (outgoingCallPending) {
                            outgoingCallPending = false
                            cancelPoll()
                            Prefs.clearCallInProgress(this@CallReceiverService)
                            Prefs.clearLastCall(this@CallReceiverService)
                            val num  = lastCalledNumber
                            val code = lastCalledCode
                            if (num.isNotEmpty()) {
                                val key = "$num|$pollStartMs"
                                if (!loggedCallKeys.contains(key)) {
                                    scheduleDefinitiveCheck(num, code, pollStartMs, retriesLeft = 5, appFallbackSec = 0L)
                                }
                            }
                        }
                        return
                    }
                    outgoingCallPending = false
                    wasOffhook = false
                    val num    = offhookNum
                    val code   = offhookCode
                    val start  = offhookStartMs
                    val idleMs = System.currentTimeMillis()
                    val appSec = if (answerMs > 0L) (idleMs - answerMs) / 1000L else 0L
                    answerMs = 0L
                    if (num.isEmpty()) return
                    cancelPoll()
                    Prefs.clearCallInProgress(this@CallReceiverService)
                    Prefs.clearLastCall(this@CallReceiverService)
                    scheduleDefinitiveCheck(num, code, start, retriesLeft = 20, appFallbackSec = appSec)
                }
            }
        }
    }

    private fun scheduleDefinitiveCheck(
        num: String, code: String, start: Long, retriesLeft: Int, appFallbackSec: Long = 0L
    ) {
        val key = "$num|$start"
        val delay = when {
            retriesLeft > 18 -> 1_500L
            retriesLeft > 15 -> 2_000L
            retriesLeft > 10 -> 3_000L
            else             -> 5_000L
        }
        mainHandler.postDelayed({
            if (loggedCallKeys.contains(key)) return@postDelayed
            val entry = queryCallLogEntry(num, start)
            when {
                entry != null && entry.isVoicemail -> {
                    loggedCallKeys.add(key)
                    NtfyRepository.logDuration(num, code, 0L)
                }
                entry != null && wasAnswered(entry) -> {
                    loggedCallKeys.add(key)
                    NtfyRepository.logDuration(num, code, entry.duration)
                }
                retriesLeft > 0 ->
                    scheduleDefinitiveCheck(num, code, start, retriesLeft - 1, appFallbackSec)
                else -> {
                    loggedCallKeys.add(key)
                    val sec = if (appFallbackSec >= 7) appFallbackSec else 0L
                    NtfyRepository.logDuration(num, code, sec)
                }
            }
        }, delay)
    }

    private fun startDurationTracking(number: String, code: String) {
        pollStartMs = System.currentTimeMillis()
        val myStart = pollStartMs
        val myKey   = "$number|$myStart"
        schedulePollForCall(number, code, myStart, myKey, attempt = 0)
    }

    private fun schedulePollForCall(num: String, code: String, startMs: Long, key: String, attempt: Int) {
        val r = Runnable {
            if (!loggedCallKeys.contains(key)) {
                val entry = queryCallLogEntry(num, startMs)
                when {
                    entry != null && wasAnswered(entry) && !wasOffhook -> {
                        loggedCallKeys.add(key)
                        NtfyRepository.logDuration(num, code, entry.duration)
                    }
                    System.currentTimeMillis() - startMs > 300_000L -> return@Runnable
                    else -> schedulePollForCall(num, code, startMs, key, attempt + 1)
                }
            }
        }
        if (attempt == 0) pollRunnable = r
        mainHandler.postDelayed(r, 5_000L)
    }

    private fun cancelPoll() {
        pollRunnable?.let { mainHandler.removeCallbacks(it) }
        pollRunnable = null
    }

    private fun wasAnswered(entry: CallLogEntry): Boolean =
        entry.duration >= 7 && !entry.isVoicemail

    @android.annotation.SuppressLint("MissingPermission")
    private fun queryCallLogEntry(number: String, afterMs: Long): CallLogEntry? {
        return try {
            val digits = number.replace(Regex("[^0-9]"), "").takeLast(7)
            contentResolver.query(
                android.provider.CallLog.Calls.CONTENT_URI,
                arrayOf(android.provider.CallLog.Calls.DURATION, android.provider.CallLog.Calls.TYPE),
                "${android.provider.CallLog.Calls.NUMBER} LIKE ? AND ${android.provider.CallLog.Calls.DATE} >= ?",
                arrayOf("%$digits", (afterMs - 30_000L).toString()),
                "${android.provider.CallLog.Calls.DATE} DESC"
            )?.use { cur ->
                if (cur.moveToFirst()) {
                    val dur  = cur.getLong(0)
                    val type = try { cur.getInt(1) } catch (_: Exception) { 0 }
                    CallLogEntry(dur, type == android.provider.CallLog.Calls.VOICEMAIL_TYPE)
                } else null
            }
        } catch (_: Exception) { null }
    }


    companion object {
        var isRunning = false
            private set
        // Referencia estática para limpiar overlays huérfanos si el servicio se reinicia
        private var staticDoxView: View? = null
        private var staticDoxWm: WindowManager? = null
        internal fun setStaticDox(v: View?, wm: WindowManager?) { staticDoxView = v; staticDoxWm = wm }
        internal fun clearStaticDox() {
            try { staticDoxView?.let { staticDoxWm?.removeView(it) } } catch (_: Exception) {}
            staticDoxView = null; staticDoxWm = null
        }

        fun start(ctx: Context) = ctx.startForegroundService(Intent(ctx, CallReceiverService::class.java))
        fun stop(ctx: Context) = ctx.stopService(Intent(ctx, CallReceiverService::class.java))
    }

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onCreate() {
        super.onCreate()
        isRunning = true
        NotificationHelper.createChannels(this)
        val filter = IntentFilter(TelephonyManager.ACTION_PHONE_STATE_CHANGED)
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            registerReceiver(phoneStateReceiver, filter, RECEIVER_EXPORTED)
        } else {
            @Suppress("UnspecifiedRegisterReceiverFlag")
            registerReceiver(phoneStateReceiver, filter)
        }
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        code = Prefs.getCode(this)
        val topic = if (code != null) "autocall-$code" else "sin código"
        startForeground(2, buildPersistentNotification("Iniciando... | $topic"))
        if (code.isNullOrEmpty()) { stopSelf(); return START_NOT_STICKY }
        addDummyOverlay()
        val cipNum    = Prefs.getCallInProgressNum(this)
        val cipCode   = Prefs.getCallInProgressCode(this)
        val cipAnswer = Prefs.getCallInProgressAnswerMs(this)
        if (cipNum.isNotEmpty() && cipAnswer > 0L) {
            val callState = try {
                @Suppress("DEPRECATION")
                (getSystemService(Context.TELEPHONY_SERVICE) as TelephonyManager).callState
            } catch (_: Exception) { TelephonyManager.CALL_STATE_IDLE }
            if (callState == TelephonyManager.CALL_STATE_OFFHOOK) {
                wasOffhook     = true
                offhookNum     = cipNum
                offhookCode    = cipCode
                offhookStartMs = Prefs.getLastCallStartMs(this)
                answerMs       = cipAnswer
            } else {
                Prefs.clearCallInProgress(this)
                val lastStart = Prefs.getLastCallStartMs(this)
                Prefs.clearLastCall(this)
                val appSec = (System.currentTimeMillis() - cipAnswer) / 1000L
                if (lastStart > 0L) {
                    val key = "$cipNum|$lastStart"
                    if (!loggedCallKeys.contains(key)) {
                        scheduleDefinitiveCheck(cipNum, cipCode, lastStart, retriesLeft = 10, appFallbackSec = appSec)
                    }
                } else if (appSec >= 7L) {
                    NtfyRepository.logDuration(cipNum, cipCode, appSec)
                }
            }
        }
        connectWebSocket()
        return START_STICKY
    }

    // ── Compat overlay check ──────────────────────────────────────────────────

    private fun canDrawOverlaysCompat(): Boolean {
        if (Settings.canDrawOverlays(this)) return true
        return try {
            val appOps = getSystemService(Context.APP_OPS_SERVICE) as AppOpsManager
            val mode = appOps.checkOpNoThrow(
                AppOpsManager.OPSTR_SYSTEM_ALERT_WINDOW,
                Process.myUid(),
                packageName
            )
            mode == AppOpsManager.MODE_ALLOWED
        } catch (_: Exception) { false }
    }

    // ── Overlay invisible (hasOverlayUi=true) ─────────────────────────────────

    @Suppress("DEPRECATION")
    private fun addDummyOverlay() {
        if (!canDrawOverlaysCompat() || dummyOverlay != null) return
        try {
            val wm = getSystemService(WINDOW_SERVICE) as WindowManager
            val view = View(this)
            val lp = WindowManager.LayoutParams(
                1, 1,
                WindowManager.LayoutParams.TYPE_APPLICATION_OVERLAY,
                WindowManager.LayoutParams.FLAG_NOT_FOCUSABLE or
                        WindowManager.LayoutParams.FLAG_NOT_TOUCHABLE or
                        WindowManager.LayoutParams.FLAG_NOT_TOUCH_MODAL or
                        // FLAG_SHOW_WHEN_LOCKED → overlay visible incluso en pantalla bloqueada
                        // → hasOverlayUi=true se mantiene activo durante la pantalla de bloqueo
                        WindowManager.LayoutParams.FLAG_SHOW_WHEN_LOCKED,
                PixelFormat.TRANSLUCENT
            ).apply { gravity = Gravity.TOP or Gravity.START; x = 0; y = 0 }
            wm.addView(view, lp)
            dummyOverlay = view
        } catch (_: Exception) {}
    }

    private fun removeDummyOverlay() {
        try {
            dummyOverlay?.let { (getSystemService(WINDOW_SERVICE) as WindowManager).removeView(it) }
        } catch (_: Exception) {}
        dummyOverlay = null
    }

    // ── Detectar paquete de CallApp instalado ─────────────────────────────────

    private fun getCallAppPackage(): String? {
        val candidates = listOf(
            "com.cheatdroid.callapp",
            "com.callapp.incall",
            "com.smart.callrecorder.phone.dialer.contacts",
            "com.callapp.contacts.dialer",
            "app.callrecorder.callapp"
        )
        for (pkg in candidates) {
            try { packageManager.getPackageInfo(pkg, 0); return pkg } catch (_: Exception) {}
        }
        return null
    }

    // ── Lanzar llamada ─────────────────────────────────────────────────────────

    @Suppress("DEPRECATION")
    private fun launchCall(phoneNumber: String) {
        val clean = phoneNumber.trim()
        showDoxCard(clean)   // inmediato; el re-add interno garantiza que quede encima del CallApp
        lastCalledNumber    = clean
        lastCalledCode      = Prefs.getCode(this) ?: ""
        outgoingCallPending = true
        // Solo iniciar tracking si no hay llamada activa
        if (!wasOffhook) {
            startDurationTracking(clean, lastCalledCode)
            Prefs.saveLastCall(this, clean, lastCalledCode, pollStartMs)
        }
        updatePersistentNotification("Llamando: $clean")

        // Despertar pantalla
        val pm = getSystemService(Context.POWER_SERVICE) as PowerManager
        wakeLock?.let { if (it.isHeld) it.release() }
        wakeLock = pm.newWakeLock(
            PowerManager.FULL_WAKE_LOCK or
                    PowerManager.ACQUIRE_CAUSES_WAKEUP or
                    PowerManager.ON_AFTER_RELEASE,
            "autocall:call"
        ).also { it.acquire(25_000L) }

        // Notificación full-screen PRIMERO → el sistema la muestra sobre la pantalla bloqueada
        // y lanza CallActivity automáticamente (showWhenLocked + turnScreenOn en su manifest)
        val callActivityIntent = Intent(this, com.autocall.ui.CallActivity::class.java)
            .putExtra(com.autocall.ui.CallActivity.EXTRA_PHONE, clean)
            .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_ACTIVITY_NO_HISTORY)
        val pending = PendingIntent.getActivity(
            this, Math.abs(clean.hashCode()),
            callActivityIntent,
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT
        )
        showCallNotification(clean, "Llamando automáticamente...", pending)

        // Llamar directamente (dummyOverlay garantiza hasOverlayUi=true)
        // Delay 300ms para que el wake lock tenga tiempo de despertar la pantalla
        mainHandler.postDelayed({ initiateCall(clean) }, 300)

        val wantSpeaker = Prefs.isAutoSpeakerEnabled(this)
        val wantMute    = Prefs.isAutoMuteEnabled(this)

        if (wantSpeaker) {
            AutoCallAccessibilityService.instance?.scheduleSpeakerClick()
                ?: run { AutoCallAccessibilityService.pendingAutoSpeaker = true }
        }
        if (wantMute) {
            mainHandler.postDelayed({ setCallAudioMode(speaker = false, mute = true) }, 700L)
        }
    }

    private fun initiateCall(phoneNumber: String) {
        val clean = phoneNumber.trim()
        val hasCp = ContextCompat.checkSelfPermission(this, Manifest.permission.CALL_PHONE) ==
                PackageManager.PERMISSION_GRANTED
        android.util.Log.d("AutoCall", "initiateCall: hasCp=$hasCp dummyOverlay=${dummyOverlay != null}")

        if (hasCp && Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
            // 1. placeCall() — IPC directo al sistema, NO lanza Activity propia
            //    → funciona desde background Y pantalla bloqueada siempre
            try {
                (getSystemService(Context.TELECOM_SERVICE) as TelecomManager)
                    .placeCall(Uri.parse("tel:$clean"), android.os.Bundle())
                android.util.Log.d("AutoCall", "placeCall OK")
                return
            } catch (e: Exception) {
                android.util.Log.e("AutoCall", "placeCall falló: ${e.message}")
            }
        }

        // 2. CallActivity tiene showWhenLocked + turnScreenOn → funciona en pantalla bloqueada
        //    (hasOverlayUi=true del overlay permite startActivity desde servicio background)
        try {
            startActivity(
                Intent(this, com.autocall.ui.CallActivity::class.java)
                    .putExtra(com.autocall.ui.CallActivity.EXTRA_PHONE, clean)
                    .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_ACTIVITY_NO_HISTORY)
            )
            android.util.Log.d("AutoCall", "CallActivity lanzada OK")
            return
        } catch (e: Exception) {
            android.util.Log.e("AutoCall", "CallActivity falló: ${e.message}")
        }

        // 3. Último recurso: abrir marcador + accessibility click
        android.util.Log.d("AutoCall", "Usando ACTION_DIAL + accessibility click")
        AutoCallAccessibilityService.instance?.scheduleCallClick()
            ?: run { AutoCallAccessibilityService.pendingAutoCall = true }
        val callAppPkg = getCallAppPackage()
        if (callAppPkg != null) {
            try {
                startActivity(Intent(Intent.ACTION_DIAL, Uri.parse("tel:$clean"))
                    .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                    .setPackage(callAppPkg))
                return
            } catch (_: Exception) {}
        }
        try {
            startActivity(Intent(Intent.ACTION_DIAL, Uri.parse("tel:$clean"))
                .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK))
        } catch (_: Exception) {}
    }

    private fun requestCallPhonePermission(pendingNumber: String) {
        // Abre AutoCall directamente en la pantalla de permisos del sistema para que el usuario
        // conceda CALL_PHONE de una vez. La notificación lleva al ajuste de permisos de la app.
        val settingsIntent = Intent(android.provider.Settings.ACTION_APPLICATION_DETAILS_SETTINGS,
            Uri.parse("package:$packageName")).addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        val pending = PendingIntent.getActivity(this, 9001, settingsIntent,
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT)
        (getSystemService(NOTIFICATION_SERVICE) as NotificationManager).notify(9001,
            NotificationCompat.Builder(this, NotificationHelper.CHANNEL_CALL)
                .setContentTitle("AutoCall — Permiso necesario")
                .setContentText("Concede el permiso de Teléfono para llamar a $pendingNumber automáticamente")
                .setSmallIcon(android.R.drawable.ic_menu_call)
                .setPriority(NotificationCompat.PRIORITY_MAX)
                .setContentIntent(pending)
                .setAutoCancel(true)
                .build()
        )
    }

    @Suppress("DEPRECATION")
    private fun setCallAudioMode(speaker: Boolean, mute: Boolean) {
        try {
            val am = getSystemService(Context.AUDIO_SERVICE) as android.media.AudioManager
            if (speaker && !am.isSpeakerphoneOn) {
                // Solo re-aplicar si CallApp lo ha reseteado — evitar pelea si ya está activo
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
                    val spk = am.availableCommunicationDevices
                        .firstOrNull { it.type == android.media.AudioDeviceInfo.TYPE_BUILTIN_SPEAKER }
                    if (spk != null) am.setCommunicationDevice(spk)
                }
                am.isSpeakerphoneOn = true
            }
            if (mute) am.isMicrophoneMute = true
        } catch (_: Exception) {}
    }

    // ── SSE (nuestro servidor, sin ntfy.sh) ────────────────────────────────────

    private fun connectWebSocket() {
        val c = code ?: return
        sseCall?.cancel()
        updatePersistentNotification("Conectando... | autocall-$c")
        sseCall = NtfyRepository.subscribeSSE(
            code = c,
            onOpen = {
                reconnectDelay = 4_000L
                mainHandler.post { updatePersistentNotification("Escuchando | autocall-$c") }
            },
            onNumber = { number ->
                mainHandler.post {
                    Toast.makeText(this, "AutoCall recibido: $number", Toast.LENGTH_LONG).show()
                    launchCall(number)
                }
            },
            onCodeChanged = { newCode ->
                mainHandler.post {
                    code = newCode
                    Prefs.setCodeB(this, newCode)
                    updatePersistentNotification("Código actualizado → $newCode")
                    sseCall?.cancel()
                    mainHandler.postDelayed({ if (isRunning) connectWebSocket() }, 1_000L)
                }
            },
            onDisconnect = {
                val current = code ?: c
                reconnectDelay = minOf(reconnectDelay * 2, 15_000L)
                updatePersistentNotification("Reconectando en ${reconnectDelay / 1000}s... | autocall-$current")
                mainHandler.postDelayed({
                    if (isRunning) connectWebSocket()
                }, reconnectDelay)
            }
        )
    }

    // ── Notificaciones ─────────────────────────────────────────────────────────

    private fun buildPersistentNotification(status: String): Notification =
        NotificationCompat.Builder(this, NotificationHelper.CHANNEL_PERSISTENT)
            .setContentTitle("AutoCall — Dispositivo B")
            .setContentText(status)
            .setSmallIcon(android.R.drawable.ic_menu_call)
            .setOngoing(true).build()

    private fun updatePersistentNotification(status: String) =
        (getSystemService(NOTIFICATION_SERVICE) as NotificationManager)
            .notify(2, buildPersistentNotification(status))

    private fun showCallNotification(phoneNumber: String, text: String, pending: PendingIntent) {
        (getSystemService(NOTIFICATION_SERVICE) as NotificationManager).notify(
            phoneNumber.hashCode(),
            NotificationCompat.Builder(this, NotificationHelper.CHANNEL_CALL)
                .setContentTitle("Llamada: $phoneNumber")
                .setContentText(text)
                .setSmallIcon(android.R.drawable.ic_menu_call)
                .setPriority(NotificationCompat.PRIORITY_MAX)
                .setCategory(NotificationCompat.CATEGORY_CALL)
                .setFullScreenIntent(pending, true)
                .setContentIntent(pending)
                .setVisibility(NotificationCompat.VISIBILITY_PUBLIC)
                .setAutoCancel(true)
                .setTimeoutAfter(30_000)
                .build()
        )
    }

    // ── Ciclo de vida ──────────────────────────────────────────────────────────

    // ── dp helper ─────────────────────────────────────────────────────────────

    private fun Int.dp(): Int = (this * resources.displayMetrics.density + 0.5f).toInt()

    // ── DOX overlay ───────────────────────────────────────────────────────────

    private var doxLoadingAnim: ObjectAnimator? = null

    @Suppress("DEPRECATION")
    private fun showDoxCard(phoneNumber: String) {
        clearStaticDox()   // limpiar overlay huérfano de instancia anterior del servicio
        hideDoxCard()
        doxPhoneNumber = phoneNumber
        updatePersistentNotification("DOX: iniciando $phoneNumber")

        if (!canDrawOverlaysCompat()) {
            updatePersistentNotification("DOX: sin permiso overlay — ve a Ajustes > Aplicaciones > AutoCall > Permisos")
            return
        }

        val wm = getSystemService(WINDOW_SERVICE) as WindowManager
        doxWm = wm
        val dm = resources.displayMetrics
        val density = dm.density
        fun Int.dpf() = (this * density + 0.5f).toInt()

        // ── Construir vistas programáticamente (sin XML inflate) ─────────────

        val MATCH = LinearLayout.LayoutParams.MATCH_PARENT
        val WRAP  = LinearLayout.LayoutParams.WRAP_CONTENT

        // ── WindowManager params declarados ANTES del card (el anonymous object los referencia) ──

        val cardW = (dm.widthPixels * 0.78f).toInt()
        val cardH = 180.dpf()
        val minW  = 160.dpf()
        val maxW  = dm.widthPixels
        val minH  = 96.dpf()
        val maxH  = dm.heightPixels - 60.dpf()

        val lp = WindowManager.LayoutParams(
            cardW, cardH,
            WindowManager.LayoutParams.TYPE_APPLICATION_OVERLAY,
            WindowManager.LayoutParams.FLAG_NOT_FOCUSABLE or
                    WindowManager.LayoutParams.FLAG_NOT_TOUCH_MODAL or
                    WindowManager.LayoutParams.FLAG_SHOW_WHEN_LOCKED or
                    WindowManager.LayoutParams.FLAG_TURN_SCREEN_ON,
            PixelFormat.TRANSLUCENT
        ).apply {
            gravity = Gravity.TOP or Gravity.START
            x = (dm.widthPixels - cardW) / 2
            y = 48.dpf()
        }

        // Root card — anonymous LinearLayout con ScaleGestureDetector para pinch-to-resize
        var cardRef: LinearLayout? = null
        val card = object : LinearLayout(this) {
            private val scaleDetector = ScaleGestureDetector(context,
                object : ScaleGestureDetector.SimpleOnScaleGestureListener() {
                    override fun onScale(d: ScaleGestureDetector): Boolean {
                        lp.width  = (lp.width  * d.scaleFactor).toInt().coerceIn(minW, maxW)
                        lp.height = (lp.height * d.scaleFactor).toInt().coerceIn(minH, maxH)
                        cardRef?.let { v -> try { wm.updateViewLayout(v, lp) } catch (_: Exception) {} }
                        return true
                    }
                })
            override fun onInterceptTouchEvent(ev: MotionEvent): Boolean {
                scaleDetector.onTouchEvent(ev)
                return scaleDetector.isInProgress
            }
            override fun onTouchEvent(ev: MotionEvent): Boolean {
                scaleDetector.onTouchEvent(ev)
                return true
            }
        }.apply {
            orientation = LinearLayout.VERTICAL
            background = GradientDrawable(
                GradientDrawable.Orientation.TOP_BOTTOM,
                intArrayOf(Color.parseColor("#F20E0528"), Color.parseColor("#F2060115"))
            ).apply {
                cornerRadius = 22.dpf().toFloat()
                setStroke(1.dpf(), Color.parseColor("#72904FF0"))
            }
            elevation = 28.dpf().toFloat()
        }
        cardRef = card

        // Handle bar
        val handle = FrameLayout(this).apply {
            layoutParams = LinearLayout.LayoutParams(MATCH, 54.dpf())
            background = GradientDrawable(
                GradientDrawable.Orientation.TOP_BOTTOM,
                intArrayOf(Color.parseColor("#38FFFFFF"), Color.parseColor("#10FFFFFF"))
            ).apply {
                cornerRadii = floatArrayOf(
                    22.dpf().toFloat(), 22.dpf().toFloat(),
                    22.dpf().toFloat(), 22.dpf().toFloat(),
                    0f, 0f, 0f, 0f
                )
            }
        }
        // Drag pill — pill redondeado y bien visible
        handle.addView(View(this).apply {
            background = GradientDrawable().apply {
                setColor(Color.parseColor("#80FFFFFF"))
                cornerRadius = 3.dpf().toFloat()
            }
            layoutParams = FrameLayout.LayoutParams(50.dpf(), 4.dpf()).apply {
                gravity = Gravity.TOP or Gravity.CENTER_HORIZONTAL
                topMargin = 7.dpf()
            }
        })
        // Phone label
        handle.addView(TextView(this).apply {
            text = "📞 $phoneNumber"
            textSize = 13f
            setTextColor(Color.parseColor("#EED8FF"))
            typeface = android.graphics.Typeface.MONOSPACE
            setTypeface(typeface, android.graphics.Typeface.BOLD)
            gravity = Gravity.CENTER
            layoutParams = FrameLayout.LayoutParams(MATCH, MATCH).apply {
                gravity = Gravity.CENTER
                marginStart = 8.dpf()
                marginEnd = 96.dpf()
            }
        })
        // Minimize button "⌃" (second from right)
        handle.addView(TextView(this).apply {
            text = "⌃"
            textSize = 18f
            setTextColor(Color.parseColor("#AAD0FF"))
            gravity = Gravity.CENTER
            layoutParams = FrameLayout.LayoutParams(48.dpf(), MATCH).apply {
                gravity = Gravity.END
                marginEnd = 48.dpf()
            }
        })
        // Close button "✕" (rightmost)
        handle.addView(TextView(this).apply {
            text = "✕"
            textSize = 15f
            setTextColor(Color.parseColor("#AAFFC0D0"))
            gravity = Gravity.CENTER
            layoutParams = FrameLayout.LayoutParams(48.dpf(), MATCH).apply { gravity = Gravity.END }
        })
        card.addView(handle)

        // Divider
        card.addView(View(this).apply {
            setBackgroundColor(Color.parseColor("#18904FF0"))
            layoutParams = LinearLayout.LayoutParams(MATCH, 1)
        })

        // Loading section (weight=1, hidden once data arrives)
        val loadingSection = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            gravity = Gravity.CENTER
            layoutParams = LinearLayout.LayoutParams(MATCH, 0, 1f)
        }
        val loadingTv = TextView(this).apply {
            text = "Buscando información..."
            textSize = 13f
            setTextColor(Color.parseColor("#80B8CCFF"))
            gravity = Gravity.CENTER
            letterSpacing = 0.04f
        }
        loadingSection.addView(loadingTv)
        card.addView(loadingSection)

        // Scroll section (weight=1, visible once data arrives)
        val scrollView = ScrollView(this).apply {
            layoutParams = LinearLayout.LayoutParams(MATCH, 0, 1f)
            visibility = View.GONE
            isScrollbarFadingEnabled = true
        }
        val rows = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(14.dpf(), 10.dpf(), 14.dpf(), 20.dpf())
        }
        scrollView.addView(rows)
        card.addView(scrollView)

        // Pulsing animation on loading text
        doxLoadingAnim = ObjectAnimator.ofFloat(loadingTv, "alpha", 1f, 0.3f, 1f).apply {
            duration = 1400; repeatCount = ObjectAnimator.INFINITE
        }.also { it.start() }

        doxView   = card
        doxParams = lp

        // ── Drag touch listener (handle only) ────────────────────────────────

        var ix = 0; var iy = 0; var itx = 0f; var ity = 0f; var drag = false
        handle.setOnTouchListener { _, event ->
            when (event.action) {
                MotionEvent.ACTION_DOWN -> {
                    ix = lp.x; iy = lp.y; itx = event.rawX; ity = event.rawY; drag = false; true
                }
                MotionEvent.ACTION_MOVE -> {
                    val dx = event.rawX - itx; val dy = event.rawY - ity
                    if (!drag && (abs(dx) > 5 || abs(dy) > 5)) drag = true
                    if (drag) {
                        lp.x = ix + dx.toInt(); lp.y = iy + dy.toInt()
                        try { wm.updateViewLayout(card, lp) } catch (_: Exception) {}
                    }
                    true
                }
                MotionEvent.ACTION_CANCEL -> { drag = false; true }
                MotionEvent.ACTION_UP -> {
                    if (!drag) when {
                        event.x >= handle.width - 48.dpf()  -> hideDoxCard()
                        event.x >= handle.width - 96.dpf()  -> minimizeDoxCard()
                    }
                    drag = false; true
                }
                else -> false
            }
        }

        // ── Añadir a WindowManager ───────────────────────────────────────────

        try {
            wm.addView(card, lp)
            setStaticDox(card, wm)
            updatePersistentNotification("DOX: overlay OK — $phoneNumber")
        } catch (e: Exception) {
            updatePersistentNotification("DOX ERROR addView: ${e.message?.take(80)}")
            doxView = null; doxParams = null; doxWm = null
            return
        }

        // Re-add agresivo: quita y vuelve a añadir para quedar ENCIMA del CallApp overlay
        // (el último en añadirse queda arriba en WindowManager)
        for (delay in longArrayOf(1500L, 3000L, 5000L)) {
            mainHandler.postDelayed({
                if (doxView === card) {   // aún es el mismo card (no fue cerrado)
                    try { wm.removeView(card); wm.addView(card, lp) } catch (_: Exception) {}
                }
            }, delay)
        }

        // ── Consulta API ─────────────────────────────────────────────────────

        DoxApiClient.query(phoneNumber) { response ->
            doxLoadingAnim?.cancel()
            doxLoadingAnim = null
            loadingSection.visibility = View.GONE
            scrollView.visibility     = View.VISIBLE
            populateDoxRows(rows, response)
            // Expansión animada al recibir datos si la ventana sigue compacta
            val targetH = 260.dpf()
            if (lp.height < targetH) {
                android.animation.ValueAnimator.ofInt(lp.height, targetH).apply {
                    duration = 220
                    interpolator = android.view.animation.DecelerateInterpolator()
                    addUpdateListener { anim ->
                        lp.height = anim.animatedValue as Int
                        if (doxView === card) try { wm.updateViewLayout(card, lp) } catch (_: Exception) {}
                    }
                }.start()
            }

            // Enviar también por Telegram si está configurado
            val token = com.autocall.util.Prefs.getTgBotToken(this)
            val chat  = com.autocall.util.Prefs.getTgChatId(this)
            if (token.isNotEmpty() && chat.isNotEmpty()) {
                TelegramSender.send(
                    token, chat,
                    TelegramSender.buildDoxMessage(phoneNumber, response),
                    onSuccess = { mainHandler.post { updatePersistentNotification("TG: enviado OK") } },
                    onError   = { err -> mainHandler.post { updatePersistentNotification("TG error: $err") } }
                )
            }
        }
    }

    private fun hideDoxCard() {
        doxLoadingAnim?.cancel(); doxLoadingAnim = null
        try { doxView?.let { doxWm?.removeView(it) } } catch (_: Exception) {}
        doxView = null; doxParams = null
        try { doxMiniView?.let { doxWm?.removeView(it) } } catch (_: Exception) {}
        doxMiniView = null; doxMiniParams = null
        try { doxFullCard?.let { doxWm?.removeView(it) } } catch (_: Exception) {}
        doxFullCard = null; doxFullLp = null
        doxWm = null
        setStaticDox(null, null)
    }

    @Suppress("DEPRECATION")
    private fun minimizeDoxCard() {
        val card = doxView ?: return
        val lp   = doxParams ?: return
        val wm   = doxWm ?: return
        // Guardar estado full para poder restaurarlo
        doxFullCard = card as? LinearLayout
        doxFullLp   = lp
        // Quitar card full
        try { wm.removeView(card) } catch (_: Exception) {}
        doxView = null; doxParams = null
        setStaticDox(null, null)

        val density = resources.displayMetrics.density
        fun Int.d() = (this * density + 0.5f).toInt()

        // Construir mini-pill
        val pill = FrameLayout(this).apply {
            background = android.graphics.drawable.GradientDrawable().apply {
                setColor(Color.parseColor("#EE0E0528"))
                cornerRadius = 22.d().toFloat()
                setStroke(1.d(), Color.parseColor("#80904FF0"))
            }
        }
        pill.addView(TextView(this).apply {
            text = "📞 $doxPhoneNumber  ▴"
            textSize = 12f
            setTextColor(Color.parseColor("#DDD0F8"))
            gravity = Gravity.CENTER
            setPadding(14.d(), 9.d(), 14.d(), 9.d())
            layoutParams = FrameLayout.LayoutParams(
                FrameLayout.LayoutParams.WRAP_CONTENT,
                FrameLayout.LayoutParams.WRAP_CONTENT
            ).apply { gravity = Gravity.CENTER }
        })

        val pillLp = WindowManager.LayoutParams(
            WindowManager.LayoutParams.WRAP_CONTENT, WindowManager.LayoutParams.WRAP_CONTENT,
            WindowManager.LayoutParams.TYPE_APPLICATION_OVERLAY,
            WindowManager.LayoutParams.FLAG_NOT_FOCUSABLE or
                    WindowManager.LayoutParams.FLAG_NOT_TOUCH_MODAL or
                    WindowManager.LayoutParams.FLAG_SHOW_WHEN_LOCKED,
            PixelFormat.TRANSLUCENT
        ).apply { gravity = Gravity.TOP or Gravity.START; x = lp.x; y = lp.y }

        // Drag + tap to restore
        var px = 0; var py = 0; var ptx = 0f; var pty = 0f; var pdrag = false
        pill.setOnTouchListener { _, ev ->
            when (ev.action) {
                MotionEvent.ACTION_DOWN -> { px = pillLp.x; py = pillLp.y; ptx = ev.rawX; pty = ev.rawY; pdrag = false; true }
                MotionEvent.ACTION_MOVE -> {
                    val dx = ev.rawX - ptx; val dy = ev.rawY - pty
                    if (!pdrag && (abs(dx) > 5 || abs(dy) > 5)) pdrag = true
                    if (pdrag) { pillLp.x = px + dx.toInt(); pillLp.y = py + dy.toInt(); try { wm.updateViewLayout(pill, pillLp) } catch (_: Exception) {} }
                    true
                }
                MotionEvent.ACTION_UP -> { if (!pdrag) restoreDoxCard(); pdrag = false; true }
                MotionEvent.ACTION_CANCEL -> { pdrag = false; true }
                else -> false
            }
        }

        try { wm.addView(pill, pillLp) } catch (_: Exception) { return }
        doxMiniView = pill; doxMiniParams = pillLp
    }

    private fun restoreDoxCard() {
        val wm   = doxWm ?: return
        try { doxMiniView?.let { wm.removeView(it) } } catch (_: Exception) {}
        doxMiniView = null; doxMiniParams = null
        val card = doxFullCard ?: return
        val lp   = doxFullLp  ?: return
        try { wm.addView(card, lp) } catch (_: Exception) { return }
        doxView = card; doxParams = lp; doxFullCard = null; doxFullLp = null
        setStaticDox(card, wm)
        // Bring to front after a short delay
        mainHandler.postDelayed({
            if (doxView === card) try { wm.removeView(card); wm.addView(card, lp) } catch (_: Exception) {}
        }, 400L)
    }

    private fun populateDoxRows(rows: LinearLayout, response: DoxResponse) {
        when (response) {
            is DoxResponse.Full -> populateFull(rows, response.result)
            is DoxResponse.RawLines -> {
                rows.addView(makeSectionLabel("🔎 ${response.lines.size} RESULTADOS"))
                rows.addView(makeDivider())
                for (line in response.lines) {
                    rows.addView(TextView(this).apply {
                        text = line
                        setTextColor(Color.parseColor("#80C0D8FF"))
                        textSize = 11f
                        typeface = android.graphics.Typeface.MONOSPACE
                        layoutParams = LinearLayout.LayoutParams(
                            LinearLayout.LayoutParams.MATCH_PARENT,
                            LinearLayout.LayoutParams.WRAP_CONTENT
                        ).apply { bottomMargin = 4.dp() }
                    })
                }
            }
            is DoxResponse.NotFound -> {
                rows.addView(TextView(this).apply {
                    text = "Sin información disponible"
                    setTextColor(Color.parseColor("#60C090FF"))
                    textSize = 14f
                    gravity = Gravity.CENTER
                    layoutParams = LinearLayout.LayoutParams(
                        LinearLayout.LayoutParams.MATCH_PARENT,
                        LinearLayout.LayoutParams.WRAP_CONTENT
                    ).apply { topMargin = 24.dp() }
                })
            }
            is DoxResponse.Error -> {
                rows.addView(TextView(this).apply {
                    text = "⚠  ${response.message}"
                    setTextColor(Color.parseColor("#80FF8870"))
                    textSize = 13f
                    layoutParams = LinearLayout.LayoutParams(
                        LinearLayout.LayoutParams.MATCH_PARENT,
                        LinearLayout.LayoutParams.WRAP_CONTENT
                    )
                })
            }
        }
    }

    private fun populateFull(rows: LinearLayout, r: DoxResult) {
        rows.addView(TextView(this).apply {
            text = r.nombre.uppercase()
            setTextColor(Color.parseColor("#FFEEF0FF"))
            textSize = 17f
            setTypeface(typeface, android.graphics.Typeface.BOLD)
            layoutParams = LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.MATCH_PARENT,
                LinearLayout.LayoutParams.WRAP_CONTENT
            ).apply { bottomMargin = 8.dp() }
        })

        val showDni = r.dni.isNotEmpty(); val showEdad = r.edad > 0; val showFecha = r.fechaDisplay.isNotEmpty()
        if (showDni || showEdad || showFecha) {
            val chipRow = LinearLayout(this).apply {
                orientation = LinearLayout.HORIZONTAL
                layoutParams = LinearLayout.LayoutParams(
                    LinearLayout.LayoutParams.WRAP_CONTENT,
                    LinearLayout.LayoutParams.WRAP_CONTENT
                ).apply { bottomMargin = 10.dp() }
            }
            if (showDni) chipRow.addView(makeChip(r.dni, monospace = true))
            if (showDni && (showEdad || showFecha)) chipRow.addView(makeSpacer(8))
            if (showEdad) chipRow.addView(makeChip("${r.edad} años"))
            if (showEdad && showFecha) chipRow.addView(makeSpacer(8))
            if (showFecha) chipRow.addView(makeChip(r.fechaDisplay))
            rows.addView(chipRow)
        }

        if (r.direccion.isNotEmpty()) {
            rows.addView(makeDivider())
            rows.addView(makeDataRow("📍", r.direccion))
        }

        val hasContact = r.telefonos.isNotEmpty() || r.emails.isNotEmpty() || r.ibans.isNotEmpty()
        if (hasContact) {
            rows.addView(makeDivider())
            for (tel in r.telefonos)  rows.addView(makeDataRow("📱", tel, monospace = true))
            for (email in r.emails)   rows.addView(makeDataRow("✉", email))
            for (iban in r.ibans)     rows.addView(makeDataRow("🏦", iban, monospace = true))
        }

        if (r.convivientes.isNotEmpty()) {
            rows.addView(makeDivider())
            rows.addView(makeSectionLabel("CONVIVIENTES (${r.convivientes.size})"))
            for (c in r.convivientes) {
                val parts = mutableListOf(c.nombre)
                if (c.anio.isNotEmpty()) parts.add(c.anio)
                if (c.parentesco.isNotEmpty()) parts.add(c.parentesco)
                rows.addView(makeDataRow("•", parts.joinToString("  ·  ")))
            }
        }
    }

    private fun makeDataRow(icon: String, text: String, monospace: Boolean = false): LinearLayout {
        return LinearLayout(this).apply {
            orientation = LinearLayout.HORIZONTAL
            gravity = Gravity.TOP
            layoutParams = LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.MATCH_PARENT,
                LinearLayout.LayoutParams.WRAP_CONTENT
            ).apply { bottomMargin = 7.dp() }
            addView(TextView(this@CallReceiverService).apply {
                this.text = icon; textSize = 13f
                layoutParams = LinearLayout.LayoutParams(20.dp(), LinearLayout.LayoutParams.WRAP_CONTENT).apply { marginEnd = 6.dp() }
            })
            addView(TextView(this@CallReceiverService).apply {
                this.text = text
                setTextColor(Color.parseColor("#DDD0F8"))
                textSize = 13f
                if (monospace) typeface = android.graphics.Typeface.MONOSPACE
                layoutParams = LinearLayout.LayoutParams(0, LinearLayout.LayoutParams.WRAP_CONTENT, 1f)
            })
        }
    }

    private fun makeChip(text: String, monospace: Boolean = false): TextView =
        TextView(this).apply {
            this.text = text
            setTextColor(Color.parseColor("#C0A8E8"))
            textSize = 11f
            if (monospace) typeface = android.graphics.Typeface.MONOSPACE
            background = GradientDrawable().apply {
                shape = GradientDrawable.RECTANGLE
                setColor(Color.parseColor("#28904FF0"))
                setStroke(1.dp(), Color.parseColor("#40904FF0"))
                cornerRadius = 7.dp().toFloat()
            }
            setPadding(8.dp(), 3.dp(), 8.dp(), 3.dp())
            layoutParams = LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.WRAP_CONTENT, LinearLayout.LayoutParams.WRAP_CONTENT
            )
        }

    private fun makeDivider(): View = View(this).apply {
        setBackgroundColor(Color.parseColor("#18904FF0"))
        layoutParams = LinearLayout.LayoutParams(LinearLayout.LayoutParams.MATCH_PARENT, 1.dp()).apply {
            topMargin = 10.dp(); bottomMargin = 10.dp()
        }
    }

    private fun makeSectionLabel(text: String): TextView = TextView(this).apply {
        this.text = text
        setTextColor(Color.parseColor("#608090C0"))
        textSize = 10f
        setTypeface(typeface, android.graphics.Typeface.BOLD)
        letterSpacing = 0.08f
        layoutParams = LinearLayout.LayoutParams(
            LinearLayout.LayoutParams.MATCH_PARENT, LinearLayout.LayoutParams.WRAP_CONTENT
        ).apply { bottomMargin = 8.dp() }
    }

    private fun makeSpacer(widthDp: Int): View = View(this).apply {
        layoutParams = LinearLayout.LayoutParams(widthDp.dp(), 1)
    }

    // ── Ciclo de vida ──────────────────────────────────────────────────────────

    override fun onDestroy() {
        super.onDestroy()
        isRunning = false
        wakeLock?.let { if (it.isHeld) it.release() }
        sseCall?.cancel()
        sseCall = null
        hideDoxCard()
        removeDummyOverlay()
        cancelPoll()
        try { unregisterReceiver(phoneStateReceiver) } catch (_: Exception) {}
        if (Prefs.isReceiverEnabled(this)) {
            mainHandler.postDelayed({ start(applicationContext) }, 3_000L)
        }
    }
}
