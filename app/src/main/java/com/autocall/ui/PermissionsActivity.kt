package com.autocall.ui

import android.Manifest
import android.app.AppOpsManager
import android.content.Intent
import android.content.pm.PackageManager
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.os.PowerManager
import android.provider.Settings
import android.widget.Button
import android.widget.TextView
import android.widget.Toast
import androidx.appcompat.app.AppCompatActivity
import androidx.core.app.ActivityCompat
import androidx.core.content.ContextCompat
import com.autocall.R
import com.autocall.util.Prefs

class PermissionsActivity : AppCompatActivity() {

    companion object {
        private const val REQ_ALL = 1000
    }

    private val role: String get() = Prefs.getRole(this) ?: "A"

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContentView(R.layout.activity_permissions)

        findViewById<TextView>(R.id.tvPermTitle).text =
            if (role == "A") "Permisos — Dispositivo A" else "Permisos — Dispositivo B"

        setupButtons()
        requestAllRuntimePermissions()
    }

    override fun onResume() {
        super.onResume()
        updateStatus()
    }

    // ── Solicitar todos los runtime perms de una vez ───────────────────────────

    private fun requestAllRuntimePermissions() {
        val needed = mutableListOf<String>()
        fun need(p: String) {
            if (ContextCompat.checkSelfPermission(this, p) != PackageManager.PERMISSION_GRANTED)
                needed.add(p)
        }
        need(Manifest.permission.CALL_PHONE)
        need(Manifest.permission.READ_PHONE_STATE)
        need(Manifest.permission.READ_CONTACTS)
        need(Manifest.permission.READ_CALL_LOG)
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU)
            need(Manifest.permission.POST_NOTIFICATIONS)

        if (needed.isNotEmpty())
            ActivityCompat.requestPermissions(this, needed.toTypedArray(), REQ_ALL)
    }

    override fun onRequestPermissionsResult(
        requestCode: Int, permissions: Array<out String>, grantResults: IntArray
    ) {
        super.onRequestPermissionsResult(requestCode, permissions, grantResults)
        updateStatus()
    }

    // ── Configurar botones ────────────────────────────────────────────────────

    private fun setupButtons() {
        // Overlay — necesario en A (botón flotante) y B (lanzar llamada en fondo)
        findViewById<Button>(R.id.btnOverlay).setOnClickListener { openOverlaySettings() }

        // Accesibilidad — solo Device A
        val rowAcc = findViewById<android.widget.LinearLayout>(R.id.rowAccessibility)
        if (role == "A") {
            rowAcc.visibility = android.view.View.VISIBLE
            findViewById<Button>(R.id.btnAccessibility).setOnClickListener {
                startActivity(Intent(Settings.ACTION_ACCESSIBILITY_SETTINGS))
                Toast.makeText(this,
                    "Busca 'AutoCall' en la lista y actívalo", Toast.LENGTH_LONG).show()
            }
        } else {
            rowAcc.visibility = android.view.View.GONE
        }

        // Contactos — principalmente para Device A (WhatsApp name lookup)
        val rowContacts = findViewById<android.widget.LinearLayout>(R.id.rowContacts)
        rowContacts.visibility = android.view.View.VISIBLE
        findViewById<Button>(R.id.btnContacts).setOnClickListener {
            ActivityCompat.requestPermissions(this,
                arrayOf(Manifest.permission.READ_CONTACTS), REQ_ALL)
        }

        // Llamadas — crítico para Device B
        val rowCall = findViewById<android.widget.LinearLayout>(R.id.rowCall)
        rowCall.visibility = android.view.View.VISIBLE
        findViewById<Button>(R.id.btnCall).setOnClickListener {
            ActivityCompat.requestPermissions(this,
                arrayOf(Manifest.permission.CALL_PHONE, Manifest.permission.READ_PHONE_STATE,
                        Manifest.permission.READ_CALL_LOG), REQ_ALL)
        }

        // Pantalla completa — Device B, Android 14+
        val rowFsi = findViewById<android.widget.LinearLayout>(R.id.rowFsi)
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
            rowFsi.visibility = android.view.View.VISIBLE
            findViewById<Button>(R.id.btnFsi).setOnClickListener {
                startActivity(Intent(Settings.ACTION_MANAGE_APP_USE_FULL_SCREEN_INTENT,
                    Uri.parse("package:$packageName")))
            }
        } else {
            rowFsi.visibility = android.view.View.GONE
        }

        // Notificaciones
        findViewById<Button>(R.id.btnNotifications).setOnClickListener {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                ActivityCompat.requestPermissions(this,
                    arrayOf(Manifest.permission.POST_NOTIFICATIONS), REQ_ALL)
            } else {
                Toast.makeText(this, "No se requiere en esta versión de Android", Toast.LENGTH_SHORT).show()
            }
        }

        // Optimización de batería
        findViewById<Button>(R.id.btnBattery).setOnClickListener {
            try {
                startActivity(Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS,
                    Uri.parse("package:$packageName")))
            } catch (_: Exception) {
                startActivity(Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS))
            }
        }

        // Continuar
        findViewById<Button>(R.id.btnContinue).setOnClickListener {
            startActivity(Intent(this, MainActivity::class.java)
                .addFlags(Intent.FLAG_ACTIVITY_CLEAR_TOP))
            finish()
        }
    }

    // ── Actualizar estado visual de cada permiso ───────────────────────────────

    private fun updateStatus() {
        fun granted(p: String) = ContextCompat.checkSelfPermission(this, p) ==
                PackageManager.PERMISSION_GRANTED

        // Overlay
        val overlayOk = canDrawOverlaysCompat()
        setStatus(R.id.tvOverlayStatus, overlayOk)

        // Accesibilidad
        setStatus(R.id.tvAccessibilityStatus, isAccessibilityEnabled())

        // Contactos
        setStatus(R.id.tvContactsStatus, granted(Manifest.permission.READ_CONTACTS))

        // Llamadas
        setStatus(R.id.tvCallStatus,
            granted(Manifest.permission.CALL_PHONE) && granted(Manifest.permission.READ_PHONE_STATE))

        // Batería — verificar exención
        try {
            val pm = getSystemService(POWER_SERVICE) as PowerManager
            val batteryOk = pm.isIgnoringBatteryOptimizations(packageName)
            // No hay TextView para batería en el layout actual; solo marcar visualmente si lo hubiera
        } catch (_: Exception) {}
    }

    private fun setStatus(viewId: Int, ok: Boolean) {
        try {
            (findViewById<TextView>(viewId)).text = if (ok) "✅" else "❌"
        } catch (_: Exception) {}
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private fun canDrawOverlaysCompat(): Boolean {
        if (Settings.canDrawOverlays(this)) return true
        return try {
            val appOps = getSystemService(APP_OPS_SERVICE) as AppOpsManager
            appOps.checkOpNoThrow(AppOpsManager.OPSTR_SYSTEM_ALERT_WINDOW,
                android.os.Process.myUid(), packageName) == AppOpsManager.MODE_ALLOWED
        } catch (_: Exception) { false }
    }

    private fun isAccessibilityEnabled(): Boolean {
        return try {
            val s = Settings.Secure.getString(contentResolver,
                Settings.Secure.ENABLED_ACCESSIBILITY_SERVICES) ?: ""
            s.contains(packageName, ignoreCase = true)
        } catch (_: Exception) { false }
    }

    private fun openOverlaySettings() {
        if (isMiui()) {
            try {
                startActivity(Intent("miui.intent.action.APP_PERM_EDITOR").apply {
                    setClassName("com.miui.securitycenter",
                        "com.miui.permcenter.permissions.PermissionsEditorActivity")
                    putExtra("extra_pkgname", packageName)
                })
                Toast.makeText(this, "Busca 'Mostrar ventanas emergentes' y actívalo",
                    Toast.LENGTH_LONG).show()
                return
            } catch (_: Exception) {}
        }
        try {
            startActivity(Intent(Settings.ACTION_MANAGE_OVERLAY_PERMISSION,
                Uri.parse("package:$packageName")))
        } catch (_: Exception) {
            startActivity(Intent(Settings.ACTION_APPLICATION_DETAILS_SETTINGS,
                Uri.parse("package:$packageName")))
            Toast.makeText(this, "Ve a Permisos → Mostrar sobre otras apps",
                Toast.LENGTH_LONG).show()
        }
    }

    private fun isMiui(): Boolean {
        return try {
            val get = Class.forName("android.os.SystemProperties")
                .getMethod("get", String::class.java)
            (get.invoke(null, "ro.miui.ui.version.name") as? String)?.isNotEmpty() == true
        } catch (_: Exception) {
            android.os.Build.MANUFACTURER.contains("xiaomi", ignoreCase = true)
        }
    }
}
