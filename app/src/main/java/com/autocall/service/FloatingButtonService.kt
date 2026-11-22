package com.autocall.service

import android.Manifest
import android.animation.AnimatorSet
import android.animation.ObjectAnimator
import android.app.AppOpsManager
import android.app.Notification
import android.app.Service
import android.content.ClipboardManager
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.graphics.Color
import android.graphics.Outline
import android.graphics.PixelFormat
import android.graphics.drawable.GradientDrawable
import android.os.Build
import android.os.Handler
import android.os.IBinder
import android.os.Looper
import android.os.Process
import android.provider.Settings
import android.view.*
import android.view.animation.AccelerateDecelerateInterpolator
import android.widget.FrameLayout
import android.widget.LinearLayout
import android.widget.ScrollView
import android.widget.TextView
import android.widget.Toast
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat
import com.autocall.R
import com.autocall.util.ContactLookup
import com.autocall.util.DoxApiClient
import com.autocall.util.DoxResponse
import com.autocall.util.NotificationHelper
import com.autocall.util.NtfyRepository
import com.autocall.util.PhoneNumberExtractor
import com.autocall.util.Prefs
import kotlinx.coroutines.*
import kotlin.math.abs

class FloatingButtonService : Service() {

    private lateinit var windowManager: WindowManager
    private lateinit var floatView: View
    private lateinit var params: WindowManager.LayoutParams
    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
    private val mainHandler = Handler(Looper.getMainLooper())
    private var isSending = false
    private var pulseAnimator: AnimatorSet? = null

    // DOX overlay fields
    private var doxView: View? = null
    private var doxParams: WindowManager.LayoutParams? = null
    private var doxWm: WindowManager? = null

    companion object {
        var isRunning = false
            private set
        fun start(ctx: Context) = ctx.startForegroundService(Intent(ctx, FloatingButtonService::class.java))
        fun stop(ctx: Context) = ctx.stopService(Intent(ctx, FloatingButtonService::class.java))
    }

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onCreate() {
        super.onCreate()
        isRunning = true
        NotificationHelper.createChannels(this)
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        val code = Prefs.getCode(this) ?: "?"
        startForeground(1, buildNotification("Activo | Código: $code"))
        if (!canDrawOverlaysCompat()) { stopForeground(STOP_FOREGROUND_REMOVE); stopSelf(); return START_NOT_STICKY }
        showFloatingButton()
        return START_STICKY
    }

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

    private fun buildNotification(text: String): Notification =
        NotificationCompat.Builder(this, NotificationHelper.CHANNEL_PERSISTENT)
            .setContentTitle("AutoCall — Dispositivo A")
            .setContentText(text)
            .setSmallIcon(android.R.drawable.ic_menu_call)
            .setOngoing(true).build()

    private fun showFloatingButton() {
        windowManager = getSystemService(WINDOW_SERVICE) as WindowManager
        floatView = LayoutInflater.from(this).inflate(R.layout.layout_floating_button, null)

        params = WindowManager.LayoutParams(
            WindowManager.LayoutParams.WRAP_CONTENT,
            WindowManager.LayoutParams.WRAP_CONTENT,
            WindowManager.LayoutParams.TYPE_APPLICATION_OVERLAY,
            WindowManager.LayoutParams.FLAG_NOT_FOCUSABLE or
                    WindowManager.LayoutParams.FLAG_NOT_TOUCH_MODAL,
            PixelFormat.TRANSLUCENT
        ).apply { gravity = Gravity.TOP or Gravity.START; x = 50; y = 300 }

        val btn = floatView.findViewById<TextView>(R.id.floatBtn)
        btn.outlineProvider = object : ViewOutlineProvider() {
            override fun getOutline(view: View, outline: Outline) {
                outline.setOval(0, 0, view.width, view.height)
                outline.alpha = 1.0f
            }
        }
        btn.clipToOutline = true

        var initialX = 0; var initialY = 0
        var initialTouchX = 0f; var initialTouchY = 0f
        var isDragging = false

        floatView.setOnTouchListener { _, event ->
            when (event.action) {
                MotionEvent.ACTION_DOWN -> {
                    initialX = params.x; initialY = params.y
                    initialTouchX = event.rawX; initialTouchY = event.rawY
                    isDragging = false; true
                }
                MotionEvent.ACTION_MOVE -> {
                    val dx = event.rawX - initialTouchX; val dy = event.rawY - initialTouchY
                    if (!isDragging && (abs(dx) > 8 || abs(dy) > 8)) isDragging = true
                    if (isDragging) {
                        params.x = initialX + dx.toInt(); params.y = initialY + dy.toInt()
                        windowManager.updateViewLayout(floatView, params)
                    }
                    true
                }
                MotionEvent.ACTION_UP -> {
                    // rawX/rawY son coordenadas absolutas de pantalla — el mismo sistema
                    // que getBoundsInScreen() de accesibilidad. Usar params.x/y causaba
                    // un offset de ~statusBarHeight porque params.y es relativo al área
                    // de contenido (debajo de la barra de estado), no a la pantalla entera.
                    if (!isDragging) onButtonTapped(event.rawX, event.rawY)
                    isDragging = false; true
                }
                MotionEvent.ACTION_CANCEL -> { isDragging = false; true }
                else -> false
            }
        }
        windowManager.addView(floatView, params)
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            floatView.post { floatView.systemGestureExclusionRects = emptyList() }
        }
        startPulseAnimation(floatView)
    }

    private fun startPulseAnimation(root: View) {
        val ring = root.findViewById<View>(R.id.glowRing) ?: return
        val interp = AccelerateDecelerateInterpolator()
        fun anim(prop: String, vararg values: Float) = ObjectAnimator.ofFloat(ring, prop, *values).apply {
            duration = 2200
            repeatCount = ObjectAnimator.INFINITE
            interpolator = interp
        }
        pulseAnimator = AnimatorSet().apply {
            playTogether(
                anim("scaleX", 1.0f, 1.18f, 1.0f),
                anim("scaleY", 1.0f, 1.18f, 1.0f),
                anim("alpha",  0.6f, 0.15f, 0.6f)
            )
            start()
        }
    }

    private fun onButtonTapped(x: Float, y: Float) {
        if (isSending) return
        val code = Prefs.getCode(this) ?: run {
            Toast.makeText(this, "Error: sin código. Ve a la app y configura.", Toast.LENGTH_LONG).show()
            return
        }

        val accessibility = AutoCallAccessibilityService.instance

        // 1. Número visible en pantalla (via accesibilidad)
        val numbers = accessibility?.getAllNumbers(x, y) ?: emptyList()
        var number: String? = numbers.firstOrNull()
        var source = if (number != null) "pantalla" else ""

        // 2. Portapapeles
        if (number == null) {
            val cb = getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
            val clip = cb.primaryClip?.getItemAt(0)?.coerceToText(this)?.toString() ?: ""
            PhoneNumberExtractor.extractAll(clip).firstOrNull()?.also {
                number = it; source = "portapapeles"
            }
        }

        // 3. Envío inmediato si se encontró número
        if (number != null) {
            doSend(code, number!!, source)
            return
        }

        // 4. Búsqueda por nombre de contacto (async) — para WhatsApp y apps que muestran nombres
        if (accessibility != null) {
            isSending = true  // bloquear taps adicionales mientras se busca
            scope.launch {
                val contactNumber = tryContactLookup(x, y)
                withContext(Dispatchers.Main) {
                    isSending = false  // liberar antes de doSend (que lo vuelve a poner a true)
                    if (contactNumber != null) {
                        doSend(code, contactNumber, "contacto")
                    } else {
                        Toast.makeText(
                            this@FloatingButtonService,
                            "Sin número en pantalla.\nCopia el número y pulsa el botón.",
                            Toast.LENGTH_LONG
                        ).show()
                    }
                }
            }
        } else {
            Toast.makeText(this,
                "Accesibilidad inactiva.\nAbre AutoCall > Dispositivo A para reactivarla.",
                Toast.LENGTH_LONG).show()
        }
    }

    private fun tryContactLookup(x: Float, y: Float): String? {
        val accessibility = AutoCallAccessibilityService.instance ?: return null
        val hasPermission = ContextCompat.checkSelfPermission(
            this, Manifest.permission.READ_CONTACTS
        ) == PackageManager.PERMISSION_GRANTED
        if (!hasPermission) return null

        val nearestTexts = accessibility.getNearestTexts(x, y)
        for (text in nearestTexts) {
            val number = ContactLookup.findNumberByName(this, text) ?: continue
            val cleaned = number.replace(Regex("[^0-9+]"), "")
            if (cleaned.replace("+", "").length >= 7) return cleaned
        }
        return null
    }

    private fun doSend(code: String, number: String, source: String) {
        if (isSending) return
        isSending = true
        scope.launch {
            NtfyRepository.send(
                code = code,
                phoneNumber = number,
                onSuccess = {
                    mainHandler.post {
                        Toast.makeText(this@FloatingButtonService, "✓ $number", Toast.LENGTH_SHORT).show()
                    }
                },
                onError = { error ->
                    mainHandler.post {
                        Toast.makeText(this@FloatingButtonService, "Error: $error", Toast.LENGTH_LONG).show()
                    }
                }
            )
            delay(300)
            withContext(Dispatchers.Main) { isSending = false }
        }
    }

    // ── dp helper ─────────────────────────────────────────────────────────────

    private fun Int.dp(): Int = (this * resources.displayMetrics.density + 0.5f).toInt()

    // ── DOX card ─────────────────────────────────────────────────────────────

    private fun showDoxCard(phoneNumber: String) {
        hideDoxCard()
        if (!canDrawOverlaysCompat()) return

        val wm = getSystemService(WINDOW_SERVICE) as WindowManager
        doxWm = wm

        val card = LayoutInflater.from(this).inflate(R.layout.layout_dox_card, null)

        // Card background
        val bg = GradientDrawable(
            GradientDrawable.Orientation.TOP_BOTTOM,
            intArrayOf(Color.parseColor("#F20C0425"), Color.parseColor("#F2080218"))
        ).apply {
            cornerRadius = 20.dp().toFloat()
            setStroke(2.dp(), Color.parseColor("#4A904FF0"))
        }
        card.background = bg
        card.elevation = 20.dp().toFloat()

        // Handle background (rounded only on top corners)
        val handleBg = GradientDrawable().apply {
            shape = GradientDrawable.RECTANGLE
            setColor(Color.parseColor("#20FFFFFF"))
            cornerRadii = floatArrayOf(
                20.dp().toFloat(), 20.dp().toFloat(), // top-left
                20.dp().toFloat(), 20.dp().toFloat(), // top-right
                0f, 0f,                               // bottom-right
                0f, 0f                                // bottom-left
            )
        }
        val handle = card.findViewById<FrameLayout>(R.id.doxHandle)
        handle.background = handleBg

        // Phone number label
        val handleNum = card.findViewById<TextView>(R.id.doxHandleNum)
        handleNum.text = phoneNumber

        // Close button (handled inside the touch listener below — the handle's
        // onTouchListener consumes events before they reach child click listeners)
        val closeBtn = card.findViewById<TextView>(R.id.doxCloseBtn)
        closeBtn.setTextColor(Color.parseColor("#55FFFFFF"))

        // Loading pulsing animation
        val loadingTv = card.findViewById<TextView>(R.id.doxLoadingTv)
        val pulseAnim = ObjectAnimator.ofFloat(loadingTv, "alpha", 1f, 0.3f, 1f).apply {
            duration = 1400
            repeatCount = ObjectAnimator.INFINITE
        }
        pulseAnim.start()
        loadingTv.tag = pulseAnim  // keep reference for cancellation

        // Card dimensions
        val dm = resources.displayMetrics
        val cardWidth  = dm.widthPixels - 20.dp()
        val cardHeight = dm.heightPixels / 2

        // WindowManager params
        val lp = WindowManager.LayoutParams(
            cardWidth,
            cardHeight,
            WindowManager.LayoutParams.TYPE_APPLICATION_OVERLAY,
            WindowManager.LayoutParams.FLAG_NOT_FOCUSABLE or
                    WindowManager.LayoutParams.FLAG_NOT_TOUCH_MODAL,
            PixelFormat.TRANSLUCENT
        ).apply {
            gravity = Gravity.TOP or Gravity.START
            x = 10.dp()
            y = dm.heightPixels / 2 - 10.dp()
        }

        doxView   = card
        doxParams = lp

        // Drag touch listener on handle only
        var ix = 0; var iy = 0
        var itx = 0f; var ity = 0f
        var drag = false

        handle.setOnTouchListener { _, event ->
            when (event.action) {
                MotionEvent.ACTION_DOWN -> {
                    ix = lp.x; iy = lp.y
                    itx = event.rawX; ity = event.rawY
                    drag = false
                    true
                }
                MotionEvent.ACTION_MOVE -> {
                    val dx = event.rawX - itx
                    val dy = event.rawY - ity
                    if (!drag && (abs(dx) > 5 || abs(dy) > 5)) drag = true
                    if (drag) {
                        lp.x = ix + dx.toInt()
                        lp.y = iy + dy.toInt()
                        try { wm.updateViewLayout(card, lp) } catch (_: Exception) {}
                    }
                    true
                }
                MotionEvent.ACTION_CANCEL -> { drag = false; true }
                MotionEvent.ACTION_UP -> {
                    // If tapped (no drag) in the close button area → dismiss
                    if (!drag && event.x >= (handle.width - 50.dp()).toFloat()) {
                        hideDoxCard()
                    }
                    drag = false
                    true
                }
                else -> false
            }
        }

        wm.addView(card, lp)

        // Fetch DOX data
        DoxApiClient.query(phoneNumber) { response ->
            val loadingLayout = card.findViewById<LinearLayout>(R.id.doxLoading)
            val scrollView    = card.findViewById<ScrollView>(R.id.doxScroll)
            val rows          = card.findViewById<LinearLayout>(R.id.doxRows)

            // Cancel loading animation
            (loadingTv.tag as? ObjectAnimator)?.cancel()

            loadingLayout.visibility = View.GONE
            scrollView.visibility    = View.VISIBLE

            populateDoxRows(rows, response)
        }
    }

    private fun hideDoxCard() {
        try {
            doxView?.let { v ->
                // Cancel loading animation if still running
                v.findViewById<TextView>(R.id.doxLoadingTv)
                    ?.let { (it.tag as? ObjectAnimator)?.cancel() }
                doxWm?.removeView(v)
            }
        } catch (_: Exception) {}
        doxView   = null
        doxParams = null
        doxWm     = null
    }

    // ── Populate rows ─────────────────────────────────────────────────────────

    private fun populateDoxRows(rows: LinearLayout, response: DoxResponse) {
        when (response) {
            is DoxResponse.Full -> populateFull(rows, response.result)

            is DoxResponse.RawLines -> {
                val label = makeSectionLabel("🔎 ${response.lines.size} RESULTADOS")
                rows.addView(label)
                rows.addView(makeDivider())
                for (line in response.lines) {
                    val tv = TextView(this).apply {
                        text = line
                        setTextColor(Color.parseColor("#80C0D8FF"))
                        textSize = 11f
                        typeface = android.graphics.Typeface.MONOSPACE
                        layoutParams = LinearLayout.LayoutParams(
                            LinearLayout.LayoutParams.MATCH_PARENT,
                            LinearLayout.LayoutParams.WRAP_CONTENT
                        ).apply { bottomMargin = 4.dp() }
                    }
                    rows.addView(tv)
                }
            }

            is DoxResponse.NotFound -> {
                val tv = TextView(this).apply {
                    text = "Sin información disponible"
                    setTextColor(Color.parseColor("#60C090FF"))
                    textSize = 14f
                    gravity = Gravity.CENTER
                    layoutParams = LinearLayout.LayoutParams(
                        LinearLayout.LayoutParams.MATCH_PARENT,
                        LinearLayout.LayoutParams.WRAP_CONTENT
                    ).apply {
                        topMargin = 24.dp()
                        gravity = Gravity.CENTER
                    }
                }
                rows.addView(tv)
            }

            is DoxResponse.Error -> {
                val tv = TextView(this).apply {
                    text = "⚠  ${response.message}"
                    setTextColor(Color.parseColor("#80FF8870"))
                    textSize = 13f
                    layoutParams = LinearLayout.LayoutParams(
                        LinearLayout.LayoutParams.MATCH_PARENT,
                        LinearLayout.LayoutParams.WRAP_CONTENT
                    )
                }
                rows.addView(tv)
            }
        }
    }

    private fun populateFull(rows: LinearLayout, r: com.autocall.util.DoxResult) {
        // 1. Name
        val nameTv = TextView(this).apply {
            text = r.nombre.uppercase()
            setTextColor(Color.parseColor("#FFEEF0FF"))
            textSize = 17f
            setTypeface(typeface, android.graphics.Typeface.BOLD)
            layoutParams = LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.MATCH_PARENT,
                LinearLayout.LayoutParams.WRAP_CONTENT
            ).apply { bottomMargin = 8.dp() }
        }
        rows.addView(nameTv)

        // 2. Chips row (DNI / edad / fecha)
        val showDni   = r.dni.isNotEmpty()
        val showEdad  = r.edad > 0
        val showFecha = r.fechaDisplay.isNotEmpty()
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

        // 3. Address
        if (r.direccion.isNotEmpty()) {
            rows.addView(makeDivider())
            rows.addView(makeDataRow("📍", r.direccion))
        }

        // 4. Contact info
        val hasContact = r.telefonos.isNotEmpty() || r.emails.isNotEmpty() || r.ibans.isNotEmpty()
        if (hasContact) {
            rows.addView(makeDivider())
            for (tel in r.telefonos)   rows.addView(makeDataRow("📱", tel, monospace = true))
            for (email in r.emails)    rows.addView(makeDataRow("✉", email))
            for (iban in r.ibans)      rows.addView(makeDataRow("🏦", iban, monospace = true))
        }

        // 5. Convivientes
        if (r.convivientes.isNotEmpty()) {
            rows.addView(makeDivider())
            rows.addView(makeSectionLabel("CONVIVIENTES (${r.convivientes.size})"))
            for (c in r.convivientes) {
                val parts = mutableListOf<String>()
                parts.add(c.nombre)
                if (c.anio.isNotEmpty())       parts.add(c.anio)
                if (c.parentesco.isNotEmpty()) parts.add(c.parentesco)
                rows.addView(makeDataRow("•", parts.joinToString("  ·  ")))
            }
        }
    }

    // ── View helpers ──────────────────────────────────────────────────────────

    private fun makeDataRow(icon: String, text: String, monospace: Boolean = false): LinearLayout {
        val row = LinearLayout(this).apply {
            orientation = LinearLayout.HORIZONTAL
            gravity = Gravity.TOP
            layoutParams = LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.MATCH_PARENT,
                LinearLayout.LayoutParams.WRAP_CONTENT
            ).apply { bottomMargin = 7.dp() }
        }

        val iconTv = TextView(this).apply {
            this.text = icon
            textSize = 13f
            layoutParams = LinearLayout.LayoutParams(20.dp(), LinearLayout.LayoutParams.WRAP_CONTENT).apply {
                marginEnd = 6.dp()
            }
        }

        val valueTv = TextView(this).apply {
            this.text = text
            setTextColor(Color.parseColor("#DDD0F8"))
            textSize = 13f
            if (monospace) typeface = android.graphics.Typeface.MONOSPACE
            layoutParams = LinearLayout.LayoutParams(
                0, LinearLayout.LayoutParams.WRAP_CONTENT, 1f
            )
        }

        row.addView(iconTv)
        row.addView(valueTv)
        return row
    }

    private fun makeChip(text: String, monospace: Boolean = false): TextView {
        return TextView(this).apply {
            this.text = text
            setTextColor(Color.parseColor("#C0A8E8"))
            textSize = 11f
            if (monospace) typeface = android.graphics.Typeface.MONOSPACE
            val chipBg = GradientDrawable().apply {
                shape = GradientDrawable.RECTANGLE
                setColor(Color.parseColor("#28904FF0"))
                setStroke(1.dp(), Color.parseColor("#40904FF0"))
                cornerRadius = 7.dp().toFloat()
            }
            background = chipBg
            setPadding(8.dp(), 3.dp(), 8.dp(), 3.dp())
            layoutParams = LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.WRAP_CONTENT,
                LinearLayout.LayoutParams.WRAP_CONTENT
            )
        }
    }

    private fun makeDivider(): View {
        return View(this).apply {
            setBackgroundColor(Color.parseColor("#18904FF0"))
            layoutParams = LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.MATCH_PARENT, 1.dp()
            ).apply {
                topMargin    = 10.dp()
                bottomMargin = 10.dp()
            }
        }
    }

    private fun makeSectionLabel(text: String): TextView {
        return TextView(this).apply {
            this.text = text
            setTextColor(Color.parseColor("#608090C0"))
            textSize = 10f
            setTypeface(typeface, android.graphics.Typeface.BOLD)
            letterSpacing = 0.08f
            layoutParams = LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.MATCH_PARENT,
                LinearLayout.LayoutParams.WRAP_CONTENT
            ).apply { bottomMargin = 8.dp() }
        }
    }

    private fun makeSpacer(widthDp: Int): View {
        return View(this).apply {
            layoutParams = LinearLayout.LayoutParams(widthDp.dp(), 1)
        }
    }

    // ── Lifecycle ─────────────────────────────────────────────────────────────

    override fun onDestroy() {
        super.onDestroy()
        isRunning = false
        hideDoxCard()
        pulseAnimator?.cancel()
        pulseAnimator = null
        scope.cancel()
        if (::floatView.isInitialized) try { windowManager.removeView(floatView) } catch (_: Exception) {}
    }
}
