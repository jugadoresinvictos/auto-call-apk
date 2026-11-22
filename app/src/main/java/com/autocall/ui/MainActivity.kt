package com.autocall.ui

import android.Manifest
import android.app.AlertDialog
import android.app.AppOpsManager
import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.os.Bundle
import android.os.Process
import android.net.Uri
import android.provider.Settings
import android.text.InputFilter
import android.text.InputType
import android.view.Gravity
import android.view.LayoutInflater
import android.view.View
import android.widget.EditText
import android.widget.LinearLayout
import android.widget.Switch
import android.widget.TextView
import android.widget.Toast
import androidx.appcompat.app.AppCompatActivity
import androidx.appcompat.app.AppCompatDelegate
import androidx.core.app.ActivityCompat
import androidx.core.content.ContextCompat
import com.autocall.BuildConfig
import com.autocall.R
import com.autocall.service.CallReceiverService
import com.autocall.service.FloatingButtonService
import com.autocall.util.NtfyRepository
import com.autocall.util.Prefs
import com.autocall.util.UpdateChecker
import com.google.zxing.integration.android.IntentIntegrator
import okhttp3.Call
import okhttp3.Callback
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import org.json.JSONObject
import java.io.IOException
import java.util.Locale
import java.util.concurrent.TimeUnit

class MainActivity : AppCompatActivity() {

    private var screen = "welcome"

    override fun onCreate(savedInstanceState: Bundle?) {
        AppCompatDelegate.setDefaultNightMode(AppCompatDelegate.MODE_NIGHT_YES)
        super.onCreate(savedInstanceState)
        UpdateChecker.check(this)

        // Manejar deep link: autocall://setup?code=MYCODE
        val uri = intent?.data
        if (uri?.scheme == "autocall" && uri.host == "setup") {
            val code = uri.getQueryParameter("code")?.trim()?.uppercase(Locale.US) ?: ""
            if (code.length >= 4) {
                Prefs.setRole(this, "B")
                Prefs.setCodeB(this, code)
                Prefs.setReceiverEnabled(this, true)
                NtfyRepository.registerDevice(Prefs.getUuid(this), code)
                if (!CallReceiverService.isRunning) CallReceiverService.start(this)
                Toast.makeText(this, "Vinculado automáticamente: $code", Toast.LENGTH_LONG).show()
            }
        }

        // Arrancar servicios si el usuario los tenía activados
        if (Prefs.isReceiverEnabled(this) && !CallReceiverService.isRunning) {
            CallReceiverService.start(this)
        }
        if (Prefs.isFloatingEnabled(this) && !FloatingButtonService.isRunning
            && canDrawOverlaysCompat()) {
            FloatingButtonService.start(this)
        }

        // Sync UUID al servidor; si el admin renombró el código, el servidor devuelve el nuevo.
        // Si el código está fijado (bloqueado por el usuario) se ignora el nuevo código.
        val existingCode = Prefs.getCode(this)
        if (!existingCode.isNullOrEmpty()) {
            NtfyRepository.registerDevice(Prefs.getUuid(this), existingCode) { newCode ->
                if (Prefs.isCodeLocked(this)) return@registerDevice
                Prefs.setCodeB(this, newCode)
                if (CallReceiverService.isRunning) {
                    CallReceiverService.stop(this)
                    CallReceiverService.start(this)
                }
                runOnUiThread {
                    Toast.makeText(this, "Código sincronizado: $newCode", Toast.LENGTH_SHORT).show()
                }
            }
        }

        showWelcome()
    }

    override fun onResume() {
        super.onResume()
        if (screen == "a") showDeviceA()
        if (screen == "b") showDeviceB()
    }

    override fun onRequestPermissionsResult(requestCode: Int, permissions: Array<out String>, grantResults: IntArray) {
        super.onRequestPermissionsResult(requestCode, permissions, grantResults)
        if (requestCode == 2002 && screen == "b") showDeviceB()
    }

    @Suppress("DEPRECATION")
    override fun onBackPressed() {
        if (screen != "welcome") showWelcome() else super.onBackPressed()
    }

    // ─── QR SCAN RESULT ───────────────────────────────────────────────────────

    override fun onActivityResult(requestCode: Int, resultCode: Int, data: Intent?) {
        val result = IntentIntegrator.parseActivityResult(requestCode, resultCode, data)
        if (result != null && !result.contents.isNullOrEmpty()) {
            applyQrCode(result.contents)
            return
        }
        super.onActivityResult(requestCode, resultCode, data)
    }

    private fun applyQrCode(raw: String) {
        try {
            val uri = android.net.Uri.parse(raw)
            val code = when {
                // autocall://setup?code=MYCODE
                uri.scheme == "autocall" && uri.host == "setup" ->
                    uri.getQueryParameter("code")
                // http://server/link?code=MYCODE
                (uri.scheme == "http" || uri.scheme == "https") && uri.path?.contains("/link") == true ->
                    uri.getQueryParameter("code")
                else -> null
            }?.trim()?.uppercase(Locale.US)

            if (code != null && code.length >= 4) {
                Prefs.setRole(this, "B")
                Prefs.setCodeB(this, code)
                Prefs.setReceiverEnabled(this, true)
                NtfyRepository.registerDevice(Prefs.getUuid(this), code)
                if (!CallReceiverService.isRunning) CallReceiverService.start(this)
                Toast.makeText(this, "✓ Vinculado: $code", Toast.LENGTH_LONG).show()
                showDeviceB()
            } else {
                Toast.makeText(this, "QR no válido para AutoCall", Toast.LENGTH_SHORT).show()
            }
        } catch (_: Exception) {
            Toast.makeText(this, "No se pudo leer el QR", Toast.LENGTH_SHORT).show()
        }
    }

    // ─── WELCOME ──────────────────────────────────────────────────────────────

    private fun showWelcome() {
        screen = "welcome"
        setContentView(R.layout.activity_main_welcome)

        val role = Prefs.getRole(this)
        if (role == "A") findViewById<View>(R.id.badgeA).visibility = View.VISIBLE
        if (role == "B") findViewById<View>(R.id.badgeB).visibility = View.VISIBLE

        findViewById<TextView>(R.id.tvAppVersion).text = "v${BuildConfig.VERSION_NAME}"
        findViewById<View>(R.id.btnSetupA).setOnClickListener { showDeviceA() }
        findViewById<View>(R.id.btnSetupB).setOnClickListener { showDeviceB() }
        // Botón de actualización manual
        try {
            findViewById<View>(R.id.btnCheckUpdate).setOnClickListener {
                UpdateChecker.checkManual(this)
            }
        } catch (_: Exception) {}

        // Acceso al panel de administración (icono ⚙ en la parte inferior)
        try {
            findViewById<View>(R.id.btnAdmin).setOnClickListener {
                showPinDialog("Panel de Administración") { showAdmin() }
            }
        } catch (_: Exception) {}
    }

    // ─── DISPOSITIVO A ────────────────────────────────────────────────────────

    private fun showDeviceA() {
        screen = "a"

        // Guardar rol A — el usuario eligió explícitamente esta sección
        Prefs.setRole(this, "A")

        // Generar código A solo si no existe todavía (NUNCA regenerar automáticamente)
        if (Prefs.getCodeA(this).isNullOrEmpty()) {
            Prefs.setCodeA(this, generateCode())
        }

        setContentView(R.layout.activity_main_a)

        val code = Prefs.getCodeA(this) ?: ""
        findViewById<TextView>(R.id.tvCodeA).text = code

        // Sincronizar código desde el servidor (segundo plano) — el admin puede pre-asignarlo
        syncCodeFromServer()
        try { findViewById<TextView>(R.id.tvAppVersion).text = "v${BuildConfig.VERSION_NAME}" } catch (_: Exception) {}

        // Copiar código
        findViewById<View>(R.id.btnCopyCode).setOnClickListener {
            val cb = getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
            cb.setPrimaryClip(ClipData.newPlainText("codigo", code))
            Toast.makeText(this, "Código copiado: $code", Toast.LENGTH_SHORT).show()
        }

        // Pedir READ_CONTACTS en silencio
        if (ContextCompat.checkSelfPermission(this, Manifest.permission.READ_CONTACTS)
            != PackageManager.PERMISSION_GRANTED) {
            ActivityCompat.requestPermissions(this, arrayOf(Manifest.permission.READ_CONTACTS), 2001)
        }

        // Aviso accesibilidad
        try {
            val warning = findViewById<View>(R.id.cardAccessibilityWarning)
            if (!isAccessibilityServiceEnabled()) {
                warning.visibility = View.VISIBLE
                findViewById<View>(R.id.btnOpenAccessibility).setOnClickListener {
                    startActivity(Intent(Settings.ACTION_ACCESSIBILITY_SETTINGS))
                }
            } else {
                warning.visibility = View.GONE
            }
        } catch (_: Exception) {}

        // Switch botón flotante
        val sw = findViewById<Switch>(R.id.switchFloating)
        sw.isChecked = Prefs.isFloatingEnabled(this)
        sw.setOnCheckedChangeListener { _, on ->
            if (on) {
                if (!canDrawOverlaysCompat()) {
                    sw.isChecked = false
                    Toast.makeText(this, "Activa el permiso 'Mostrar sobre otras apps' primero", Toast.LENGTH_LONG).show()
                    startActivity(Intent(Settings.ACTION_MANAGE_OVERLAY_PERMISSION, Uri.parse("package:$packageName")))
                    return@setOnCheckedChangeListener
                }
                Prefs.setFloatingEnabled(this, true)
                FloatingButtonService.start(this)
            } else {
                Prefs.setFloatingEnabled(this, false)
                FloatingButtonService.stop(this)
            }
        }

        findViewById<View>(R.id.btnBack).setOnClickListener { showWelcome() }
    }

    // ─── DISPOSITIVO B ────────────────────────────────────────────────────────

    private fun showDeviceB() {
        screen = "b"

        // ────────────────────────────────────────────────────────────────────
        // NUNCA establecer rol ni código aquí al entrar en la pantalla.
        // El rol "B" solo se guarda cuando el usuario pulsa "Vincular".
        // Mostrar "vinculado" solo si el rol YA ES "B" y el código B existe.
        // Así se elimina el auto-vinculado que ocurría cuando Dispositivo A
        // había guardado un código y esta pantalla lo leía sin permiso del usuario.
        // ────────────────────────────────────────────────────────────────────
        val alreadyLinked = Prefs.getRole(this) == "B" && !Prefs.getCodeB(this).isNullOrEmpty()

        setContentView(R.layout.activity_main_b)

        val sectionUnlinked = findViewById<View>(R.id.sectionUnlinked)
        val sectionLinked   = findViewById<View>(R.id.sectionLinked)

        if (!alreadyLinked) {
            // ── Sección: no vinculado → pedir código ──────────────────────
            sectionUnlinked.visibility = View.VISIBLE
            sectionLinked.visibility   = View.GONE

            val etCode = findViewById<EditText>(R.id.etCode)

            // Si el usuario volvió por accidente y ya tenía un código B guardado,
            // pre-rellenarlo para que solo tenga que confirmar
            val savedCodeB = Prefs.getCodeB(this)
            if (!savedCodeB.isNullOrEmpty()) etCode.setText(savedCodeB)

            // Botón escanear QR
            try {
                findViewById<View>(R.id.btnScanQR).setOnClickListener {
                    IntentIntegrator(this)
                        .setPrompt("Escanea el QR del panel de administración")
                        .setBeepEnabled(false)
                        .setOrientationLocked(true)
                        .initiateScan()
                }
            } catch (_: Exception) {}

            findViewById<View>(R.id.btnLink).setOnClickListener {
                val entered = etCode.text.toString().trim().uppercase(Locale.US)
                if (entered.length < 4) {
                    Toast.makeText(this, "Introduce el código del Dispositivo A (mínimo 4 caracteres)", Toast.LENGTH_SHORT).show()
                    return@setOnClickListener
                }
                // Solo aquí se guarda el rol B y el código
                Prefs.setRole(this, "B")
                Prefs.setCodeB(this, entered)
                NtfyRepository.registerDevice(Prefs.getUuid(this), entered)
                showDeviceB()
            }

        } else {
            // ── Sección: vinculado → mostrar estado y switch ───────────────
            sectionUnlinked.visibility = View.GONE
            sectionLinked.visibility   = View.VISIBLE

            val code = Prefs.getCodeB(this) ?: ""
            findViewById<TextView>(R.id.tvCodeB).text = code
            try { findViewById<TextView>(R.id.tvAppVersion).text = "v${BuildConfig.VERSION_NAME}" } catch (_: Exception) {}

            // Switch fijar código
            val swLock  = findViewById<Switch>(R.id.switchLockCode)
            val tvBadge = findViewById<TextView>(R.id.tvLinkedBadge)
            val tvLockDesc = findViewById<TextView>(R.id.tvLockDesc)
            fun applyLockUi(locked: Boolean) {
                if (locked) {
                    tvBadge.text = "🔒 Fijado"
                    tvLockDesc.text = "El código está fijado — no cambia solo"
                } else {
                    tvBadge.text = "⬤ Listo"
                    tvLockDesc.text = "El código no cambiará automáticamente"
                }
            }
            swLock.isChecked = Prefs.isCodeLocked(this)
            applyLockUi(swLock.isChecked)
            swLock.setOnCheckedChangeListener { _, locked ->
                Prefs.setCodeLocked(this, locked)
                applyLockUi(locked)
                val msg = if (locked) "Código fijado — no se sincronizará automáticamente"
                          else "Código libre — se actualizará si el admin lo cambia"
                Toast.makeText(this, msg, Toast.LENGTH_SHORT).show()
            }


            // Pedir CALL_PHONE y READ_CALL_LOG en silencio si no están concedidos
            val missingPerms = mutableListOf<String>()
            if (ContextCompat.checkSelfPermission(this, Manifest.permission.CALL_PHONE) != PackageManager.PERMISSION_GRANTED)
                missingPerms.add(Manifest.permission.CALL_PHONE)
            if (ContextCompat.checkSelfPermission(this, Manifest.permission.READ_CALL_LOG) != PackageManager.PERMISSION_GRANTED)
                missingPerms.add(Manifest.permission.READ_CALL_LOG)
            if (missingPerms.isNotEmpty())
                ActivityCompat.requestPermissions(this, missingPerms.toTypedArray(), 2002)

            val sw = findViewById<Switch>(R.id.switchReceiver)
            sw.isChecked = Prefs.isReceiverEnabled(this)
            sw.setOnCheckedChangeListener { _, on ->
                if (on) {
                    if (!canDrawOverlaysCompat()) {
                        sw.isChecked = false
                        Toast.makeText(this,
                            "Para llamadas automáticas activa 'Mostrar sobre otras apps' primero",
                            Toast.LENGTH_LONG).show()
                        startActivity(Intent(Settings.ACTION_MANAGE_OVERLAY_PERMISSION,
                            Uri.parse("package:$packageName")))
                        return@setOnCheckedChangeListener
                    }
                    Prefs.setReceiverEnabled(this, true)
                    CallReceiverService.start(this)
                } else {
                    Prefs.setReceiverEnabled(this, false)
                    CallReceiverService.stop(this)
                }
            }

            // Permiso CALL_PHONE: pedir automáticamente si no está concedido
            if (ContextCompat.checkSelfPermission(this, Manifest.permission.CALL_PHONE)
                != PackageManager.PERMISSION_GRANTED) {
                ActivityCompat.requestPermissions(this,
                    arrayOf(Manifest.permission.CALL_PHONE), 2002)
            }
            try {
                val warnCall = findViewById<View>(R.id.cardCallPhoneWarning)
                if (ContextCompat.checkSelfPermission(this, Manifest.permission.CALL_PHONE)
                    != PackageManager.PERMISSION_GRANTED) {
                    warnCall.visibility = View.VISIBLE
                    findViewById<View>(R.id.btnRequestCallPhone).setOnClickListener {
                        ActivityCompat.requestPermissions(this,
                            arrayOf(Manifest.permission.CALL_PHONE), 2002)
                    }
                } else {
                    warnCall.visibility = View.GONE
                }
            } catch (_: Exception) {}

            // Switches de audio automático
            val swSpeaker = findViewById<Switch>(R.id.switchAutoSpeaker)
            swSpeaker.isChecked = Prefs.isAutoSpeakerEnabled(this)
            swSpeaker.setOnCheckedChangeListener { _, on ->
                Prefs.setAutoSpeaker(this, on)
            }

            val swMute = findViewById<Switch>(R.id.switchAutoMute)
            swMute.isChecked = Prefs.isAutoMuteEnabled(this)
            swMute.setOnCheckedChangeListener { _, on ->
                Prefs.setAutoMute(this, on)
            }

            // Abrir ajustes de apps predeterminadas para que el usuario elija CallApp como marcador
            try {
                findViewById<View>(R.id.btnSetDefaultDialer).setOnClickListener {
                    Toast.makeText(this, "Ve a 'App de teléfono' y selecciona CallApp", Toast.LENGTH_LONG).show()
                    try {
                        startActivity(Intent(Settings.ACTION_MANAGE_DEFAULT_APPS_SETTINGS))
                    } catch (_: Exception) {
                        startActivity(Intent(Settings.ACTION_APPLICATION_SETTINGS))
                    }
                }
            } catch (_: Exception) {}

            // Desvincular: limpiar código B y rol sin tocar el código A
            findViewById<View>(R.id.btnUnlink).setOnClickListener {
                Prefs.setReceiverEnabled(this, false)
                CallReceiverService.stop(this)
                Prefs.clearCodeB(this)
                Prefs.setRole(this, "")
                showDeviceB()
            }
        }

        findViewById<View>(R.id.btnBack).setOnClickListener { showWelcome() }
    }

    // ─── PANEL DE ADMINISTRACIÓN ──────────────────────────────────────────────

    private fun showPinDialog(title: String, onSuccess: () -> Unit) {
        val view = layoutInflater.inflate(R.layout.dialog_pin, null)
        val etPin = view.findViewById<EditText>(R.id.etPin)

        val dialog = AlertDialog.Builder(this)
            .setView(view)
            .setCancelable(true)
            .create()
        dialog.window?.setBackgroundDrawableResource(android.R.color.transparent)

        view.findViewById<View>(R.id.btnPinCancel).setOnClickListener {
            dialog.dismiss()
        }
        view.findViewById<View>(R.id.btnPinAccess).setOnClickListener {
            val entered = etPin.text.toString()
            if (entered == Prefs.getAdminPin(this)) {
                dialog.dismiss()
                onSuccess()
            } else {
                Toast.makeText(this, "PIN incorrecto", Toast.LENGTH_SHORT).show()
                etPin.text.clear()
            }
        }

        dialog.show()
    }

    private fun showAdmin() {
        screen = "admin"
        setContentView(R.layout.activity_admin)

        val role = Prefs.getRole(this) ?: ""
        val code = when (role) {
            "A" -> Prefs.getCodeA(this) ?: ""
            "B" -> Prefs.getCodeB(this) ?: ""
            else -> ""
        }

        // Mostrar código y rol activo
        findViewById<TextView>(R.id.tvAdminCode).text = code.ifEmpty { "------" }
        findViewById<TextView>(R.id.tvAdminTopic).text =
            if (code.isEmpty()) "sin vincular" else "79.110.49.170 · código: $code"
        findViewById<TextView>(R.id.tvAdminRoleBadge).text = when (role) {
            "A" -> "Dispositivo A"
            "B" -> "Dispositivo B"
            else -> "Sin rol"
        }
        updatePinMask()

        // Copiar código actual
        findViewById<View>(R.id.btnCopyAdminCode).setOnClickListener {
            if (code.isNotEmpty()) {
                val cb = getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
                cb.setPrimaryClip(ClipData.newPlainText("codigo", code))
                Toast.makeText(this, "Código copiado: $code", Toast.LENGTH_SHORT).show()
            }
        }

        // Generar código aleatorio
        val etNew = findViewById<EditText>(R.id.etAdminNewCode)
        findViewById<View>(R.id.btnAdminRandom).setOnClickListener {
            etNew.setText(generateCode())
        }

        // Guardar nuevo código
        findViewById<View>(R.id.btnAdminSave).setOnClickListener {
            val newCode = etNew.text.toString().trim().uppercase(Locale.US)
            if (newCode.length < 4) {
                Toast.makeText(this, "El código debe tener al menos 4 caracteres", Toast.LENGTH_SHORT).show()
                return@setOnClickListener
            }
            when (role) {
                "A" -> {
                    Prefs.setCodeA(this, newCode)
                    if (FloatingButtonService.isRunning) {
                        FloatingButtonService.stop(this)
                        FloatingButtonService.start(this)
                    }
                }
                "B" -> {
                    Prefs.setCodeB(this, newCode)
                    if (CallReceiverService.isRunning) {
                        CallReceiverService.stop(this)
                        CallReceiverService.start(this)
                    }
                }
                else -> {
                    Toast.makeText(this, "Selecciona primero el rol del dispositivo (A o B)", Toast.LENGTH_LONG).show()
                    return@setOnClickListener
                }
            }
            Toast.makeText(this, "Código actualizado: $newCode", Toast.LENGTH_SHORT).show()
            showAdmin()
        }

        // Historial de llamadas — abre el panel web dentro de la app
        findViewById<View>(R.id.btnCallHistory).setOnClickListener {
            startActivity(Intent(this, AdminWebActivity::class.java))
        }

        // Contabilidad — abre directamente la pestaña de cobros
        findViewById<View>(R.id.btnContabilidad).setOnClickListener {
            startActivity(
                Intent(this, AdminWebActivity::class.java)
                    .putExtra(AdminWebActivity.EXTRA_TAB, "contabilidad")
            )
        }

        // Cambiar PIN
        findViewById<View>(R.id.btnChangePIN).setOnClickListener {
            showChangePinDialog()
        }

        // Telegram DOX — cargar valores guardados
        val etTgToken = findViewById<EditText>(R.id.etTgBotToken)
        val etTgChat  = findViewById<EditText>(R.id.etTgChatId)
        etTgToken.setText(Prefs.getTgBotToken(this))
        etTgChat.setText(Prefs.getTgChatId(this))
        findViewById<View>(R.id.btnTgSave).setOnClickListener {
            val token = etTgToken.text.toString().trim()
            val chat  = etTgChat.text.toString().trim()
            Prefs.setTgBotToken(this, token)
            Prefs.setTgChatId(this, chat)
            Toast.makeText(this, "Telegram guardado", Toast.LENGTH_SHORT).show()
        }
        val tgMainHandler = android.os.Handler(android.os.Looper.getMainLooper())
        findViewById<View>(R.id.btnTgTest).setOnClickListener {
            val token = etTgToken.text.toString().trim()
            val chat  = etTgChat.text.toString().trim()
            if (token.isEmpty() || chat.isEmpty()) {
                Toast.makeText(this, "Introduce Bot Token y Chat ID primero", Toast.LENGTH_SHORT).show()
                return@setOnClickListener
            }
            Toast.makeText(this, "Enviando prueba...", Toast.LENGTH_SHORT).show()
            com.autocall.util.TelegramSender.sendTest(
                token, chat,
                onSuccess = { tgMainHandler.post { Toast.makeText(this, "[v50.5] Telegram OK - mensaje enviado", Toast.LENGTH_LONG).show() } },
                onError   = { err -> tgMainHandler.post { Toast.makeText(this, "[v50.5] Error: $err", Toast.LENGTH_LONG).show() } }
            )
        }

        findViewById<View>(R.id.btnBack).setOnClickListener { showWelcome() }
    }

    private fun updatePinMask() {
        try {
            val len = Prefs.getAdminPin(this).length
            findViewById<TextView>(R.id.tvPinMasked).text = "•".repeat(len)
        } catch (_: Exception) {}
    }

    private fun showChangePinDialog() {
        val density = resources.displayMetrics.density
        fun dp(v: Int) = (v * density).toInt()

        val etCurrent = EditText(this).apply {
            inputType = InputType.TYPE_CLASS_NUMBER or InputType.TYPE_NUMBER_VARIATION_PASSWORD
            maxLines = 1; gravity = Gravity.CENTER; textSize = 22f
            setTextColor(0xFFFFFFFF.toInt()); setHintTextColor(0xFF3A3A5A.toInt())
            hint = "PIN actual"; filters = arrayOf(InputFilter.LengthFilter(8))
            setPadding(dp(14), dp(12), dp(14), dp(12))
            background = ContextCompat.getDrawable(this@MainActivity, R.drawable.card_bg)
        }
        val etNew1 = EditText(this).apply {
            inputType = InputType.TYPE_CLASS_NUMBER or InputType.TYPE_NUMBER_VARIATION_PASSWORD
            maxLines = 1; gravity = Gravity.CENTER; textSize = 22f
            setTextColor(0xFFFFFFFF.toInt()); setHintTextColor(0xFF3A3A5A.toInt())
            hint = "Nuevo PIN"; filters = arrayOf(InputFilter.LengthFilter(8))
            setPadding(dp(14), dp(12), dp(14), dp(12))
            background = ContextCompat.getDrawable(this@MainActivity, R.drawable.card_bg)
        }
        val etNew2 = EditText(this).apply {
            inputType = InputType.TYPE_CLASS_NUMBER or InputType.TYPE_NUMBER_VARIATION_PASSWORD
            maxLines = 1; gravity = Gravity.CENTER; textSize = 22f
            setTextColor(0xFFFFFFFF.toInt()); setHintTextColor(0xFF3A3A5A.toInt())
            hint = "Confirmar PIN"; filters = arrayOf(InputFilter.LengthFilter(8))
            setPadding(dp(14), dp(12), dp(14), dp(12))
            background = ContextCompat.getDrawable(this@MainActivity, R.drawable.card_bg)
        }

        val container = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(dp(24), dp(16), dp(24), dp(8))
            addView(etCurrent)
            addView(View(context).apply { layoutParams = LinearLayout.LayoutParams(1, dp(10)) })
            addView(etNew1)
            addView(View(context).apply { layoutParams = LinearLayout.LayoutParams(1, dp(10)) })
            addView(etNew2)
        }

        AlertDialog.Builder(this)
            .setTitle("Cambiar PIN")
            .setView(container)
            .setPositiveButton("Guardar") { _, _ ->
                val current = etCurrent.text.toString()
                val n1 = etNew1.text.toString()
                val n2 = etNew2.text.toString()
                when {
                    current != Prefs.getAdminPin(this) ->
                        Toast.makeText(this, "PIN actual incorrecto", Toast.LENGTH_SHORT).show()
                    n1.length < 4 ->
                        Toast.makeText(this, "El nuevo PIN debe tener al menos 4 dígitos", Toast.LENGTH_SHORT).show()
                    n1 != n2 ->
                        Toast.makeText(this, "Los PINs no coinciden", Toast.LENGTH_SHORT).show()
                    else -> {
                        Prefs.setAdminPin(this, n1)
                        Toast.makeText(this, "PIN actualizado", Toast.LENGTH_SHORT).show()
                        updatePinMask()
                    }
                }
            }
            .setNegativeButton("Cancelar", null)
            .show()
    }

    // ─── UTILS ────────────────────────────────────────────────────────────────

    private fun isAccessibilityServiceEnabled(): Boolean {
        val enabled = Settings.Secure.getString(
            contentResolver,
            Settings.Secure.ENABLED_ACCESSIBILITY_SERVICES
        ) ?: return false
        return enabled.contains(packageName, ignoreCase = true)
    }

    private fun canDrawOverlaysCompat(): Boolean {
        if (Settings.canDrawOverlays(this)) return true
        // Fallback: on some Android 14 emulator builds Settings.canDrawOverlays()
        // returns false even when appops has MODE_ALLOWED. Check AppOps directly.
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

    private fun syncCodeFromServer() {
        val client = OkHttpClient.Builder()
            .connectTimeout(5, TimeUnit.SECONDS)
            .readTimeout(5, TimeUnit.SECONDS)
            .build()
        val req = Request.Builder().url("http://79.110.49.170:9090/device-code").build()
        client.newCall(req).enqueue(object : Callback {
            override fun onFailure(call: Call, e: IOException) {}
            override fun onResponse(call: Call, response: Response) {
                try {
                    val body = response.body?.string() ?: return
                    response.close()
                    val serverCode = JSONObject(body).optString("code", "").trim().uppercase(Locale.US)
                    if (serverCode.length >= 4 && serverCode != Prefs.getCodeA(this@MainActivity)) {
                        Prefs.setCodeA(this@MainActivity, serverCode)
                        runOnUiThread {
                            if (screen == "a") {
                                try { findViewById<TextView>(R.id.tvCodeA).text = serverCode } catch (_: Exception) {}
                            }
                        }
                    }
                } catch (_: Exception) {}
            }
        })
    }

    private fun generateCode(): String {
        val chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
        return (1..6).map { chars.random() }.joinToString("")
    }
}
