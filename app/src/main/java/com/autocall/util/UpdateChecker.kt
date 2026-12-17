package com.autocall.util

import android.app.Activity
import android.app.AlertDialog
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.os.Build
import android.provider.Settings
import android.view.LayoutInflater
import android.widget.*
import androidx.core.content.FileProvider
import com.autocall.BuildConfig
import com.autocall.R
import okhttp3.*
import java.io.File
import java.io.FileOutputStream
import java.util.concurrent.TimeUnit

object UpdateChecker {

    private const val SERVER      = "http://79.110.49.170:9090"
    private const val VERSION_URL = "$SERVER/version.txt"
    private const val NOTES_URL   = "$SERVER/notes.txt"
    private const val APK_URL     = "$SERVER/autocall-latest.apk"
    private const val PREF_NAME   = "update_checker"
    private const val KEY_SKIPPED = "skipped_version"

    // Cliente rápido para version.txt y notes.txt
    private val checkClient = OkHttpClient.Builder()
        .connectTimeout(5, TimeUnit.SECONDS)
        .readTimeout(5, TimeUnit.SECONDS)
        .build()

    // Cliente lento solo para descarga del APK
    private val client = OkHttpClient.Builder()
        .connectTimeout(10, TimeUnit.SECONDS)
        .readTimeout(5, TimeUnit.MINUTES)
        .build()

    /** Comprobación silenciosa al iniciar la app. Solo muestra diálogo si hay versión nueva. */
    fun check(activity: Activity) = fetchVersion(activity, silent = true)

    /** Comprobación manual: inicia el usuario tocando "Buscar actualización". */
    fun checkManual(activity: Activity) {
        Toast.makeText(activity, "Comprobando actualizaciones...", Toast.LENGTH_SHORT).show()
        fetchVersion(activity, silent = false)
    }

    private fun fetchVersion(activity: Activity, silent: Boolean) {
        checkClient.newCall(Request.Builder().url(VERSION_URL).build())
            .enqueue(object : Callback {
                override fun onFailure(call: Call, e: java.io.IOException) {
                    if (!silent) activity.runOnUiThread {
                        val msg = e.message ?: "sin detalle"
                        Toast.makeText(activity, "Sin conexión con el servidor: $msg", Toast.LENGTH_LONG).show()
                    }
                }

                override fun onResponse(call: Call, response: Response) {
                    val raw = response.body?.string() ?: return
                    response.close()
                    // Strip UTF-8 BOM (U+FEFF) que PowerShell Set-Content añade a veces
                    val serverVer = raw.filter { it.code != 0xFEFF }.trim()
                    if (serverVer.isEmpty()) {
                        if (!silent) activity.runOnUiThread {
                            Toast.makeText(activity, "Respuesta inválida del servidor.", Toast.LENGTH_LONG).show()
                        }
                        return
                    }
                    try {
                        fun versionCompare(a: String, b: String): Int {
                            val pa = a.split(".").map { it.toIntOrNull() ?: 0 }
                            val pb = b.split(".").map { it.toIntOrNull() ?: 0 }
                            val len = maxOf(pa.size, pb.size)
                            for (i in 0 until len) {
                                val diff = (pa.getOrElse(i) { 0 }) - (pb.getOrElse(i) { 0 })
                                if (diff != 0) return diff
                            }
                            return 0
                        }

                        if (versionCompare(serverVer, BuildConfig.VERSION_NAME) <= 0) {
                            if (!silent) activity.runOnUiThread {
                                Toast.makeText(activity,
                                    "Ya tienes la última versión (v${BuildConfig.VERSION_NAME})",
                                    Toast.LENGTH_LONG).show()
                            }
                            return
                        }

                        // En comprobación silenciosa, no molestar si ya se pospuso esta versión
                        if (silent) {
                            val skipped = activity.getSharedPreferences(PREF_NAME, Context.MODE_PRIVATE)
                                .getString(KEY_SKIPPED, "")
                            if (skipped == serverVer) return
                        }

                        activity.runOnUiThread { fetchNotesAndShow(activity, serverVer) }
                    } catch (_: Exception) {}
                }
            })
    }

    private fun fetchNotesAndShow(activity: Activity, newVersion: String) {
        checkClient.newCall(Request.Builder().url(NOTES_URL).build())
            .enqueue(object : Callback {
                override fun onFailure(call: Call, e: java.io.IOException) {
                    activity.runOnUiThread { showUpdateDialog(activity, newVersion, "") }
                }
                override fun onResponse(call: Call, response: Response) {
                    val code = response.code
                    val body = response.body?.string()?.trim() ?: ""
                    response.close()
                    // Si el servidor devuelve un error HTML (404, 500...), ignorarlo
                    val notes = if (code == 200 && !body.startsWith("<")) body else ""
                    activity.runOnUiThread { showUpdateDialog(activity, newVersion, notes) }
                }
            })
    }

    private fun showUpdateDialog(activity: Activity, newVersion: String, rawNotes: String) {
        val view = LayoutInflater.from(activity).inflate(R.layout.dialog_update, null)

        view.findViewById<TextView>(R.id.tvCurrentVersion).text =
            "v${BuildConfig.VERSION_NAME}"
        view.findViewById<TextView>(R.id.tvNewVersion).text = "v$newVersion"

        val notesText = if (rawNotes.isNotEmpty()) {
            rawNotes.lines()
                .filter { it.isNotBlank() }
                .joinToString("\n") { "•  ${it.trimStart('-', '•', ' ')}" }
        } else {
            "•  Mejoras de rendimiento y estabilidad"
        }
        view.findViewById<TextView>(R.id.tvNotes).text = notesText

        val dialog = AlertDialog.Builder(activity)
            .setView(view)
            .setCancelable(false)
            .create()
        dialog.window?.setBackgroundDrawableResource(android.R.color.transparent)

        view.findViewById<TextView>(R.id.btnSkip).setOnClickListener {
            activity.getSharedPreferences(PREF_NAME, Context.MODE_PRIVATE)
                .edit().putString(KEY_SKIPPED, newVersion).apply()
            dialog.dismiss()
        }
        view.findViewById<TextView>(R.id.btnUpdate).setOnClickListener {
            activity.getSharedPreferences(PREF_NAME, Context.MODE_PRIVATE)
                .edit().putString(KEY_SKIPPED, newVersion).apply()
            dialog.dismiss()
            startDownload(activity, newVersion)
        }

        dialog.show()
    }

    private fun startDownload(activity: Activity, newVersion: String) {
        // Verificar permiso de instalación de apps desconocidas
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O &&
            !activity.packageManager.canRequestPackageInstalls()) {
            AlertDialog.Builder(activity)
                .setTitle("Permiso necesario (una sola vez)")
                .setMessage(
                    "Para instalar la actualización automáticamente, activa\n" +
                    "'Instalar apps desconocidas' para AutoCall.\n\n" +
                    "Después vuelve a la app y toca 'Buscar actualización'."
                )
                .setPositiveButton("Ir a ajustes") { _, _ ->
                    activity.startActivity(Intent(
                        Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES,
                        Uri.parse("package:${activity.packageName}")
                    ))
                }
                .setNegativeButton("Cancelar", null)
                .show()
            return
        }

        val view = LayoutInflater.from(activity).inflate(R.layout.dialog_download, null)
        view.findViewById<TextView>(R.id.tvDownloadVersion).text = "v${BuildConfig.VERSION_NAME}  →  v$newVersion"

        val progressBar = view.findViewById<ProgressBar>(R.id.progressDownload)
        val tvPercent   = view.findViewById<TextView>(R.id.tvPercent)
        val tvInfo      = view.findViewById<TextView>(R.id.tvDownloadInfo)
        val tvSpeed     = view.findViewById<TextView>(R.id.tvDownloadSpeed)

        val dialog = AlertDialog.Builder(activity)
            .setView(view)
            .setCancelable(false)
            .create()
        dialog.window?.setBackgroundDrawableResource(android.R.color.transparent)
        dialog.show()

        // Descarga en segundo plano con progreso en tiempo real
        client.newCall(Request.Builder().url(APK_URL).build())
            .enqueue(object : Callback {
                override fun onFailure(call: Call, e: java.io.IOException) {
                    activity.runOnUiThread {
                        dialog.dismiss()
                        Toast.makeText(activity, "Error de conexión: ${e.message}", Toast.LENGTH_LONG).show()
                    }
                }

                override fun onResponse(call: Call, response: Response) {
                    try {
                        val body = response.body ?: throw Exception("Respuesta vacía del servidor")
                        val totalBytes = body.contentLength()

                        val dir = File(activity.cacheDir, "updates").also { it.mkdirs() }
                        val apk = File(dir, "update.apk")

                        var downloaded = 0L
                        var speedWindowStart = System.currentTimeMillis()
                        var speedWindowBytes = 0L
                        val buffer = ByteArray(8_192)

                        body.byteStream().use { input ->
                            FileOutputStream(apk).use { output ->
                                while (true) {
                                    val read = input.read(buffer)
                                    if (read == -1) break
                                    output.write(buffer, 0, read)
                                    downloaded += read
                                    speedWindowBytes += read
                                    if (totalBytes > 0) {
                                        val pct     = (downloaded * 100 / totalBytes).toInt()
                                        val dlMb    = "%.1f".format(downloaded / 1_048_576f)
                                        val totalMb = "%.1f".format(totalBytes / 1_048_576f)
                                        val now     = System.currentTimeMillis()
                                        val elapsed = now - speedWindowStart
                                        var speedText: String? = null
                                        if (elapsed >= 800) {
                                            val kbps = speedWindowBytes * 1000f / elapsed / 1024f
                                            speedText = if (kbps >= 1024f)
                                                "%.1f MB/s".format(kbps / 1024f)
                                            else
                                                "%.0f KB/s".format(kbps)
                                            speedWindowStart = now
                                            speedWindowBytes = 0L
                                        }
                                        activity.runOnUiThread {
                                            progressBar.progress = pct
                                            tvPercent.text       = "$pct%"
                                            tvInfo.text          = "$dlMb MB de $totalMb MB"
                                            if (speedText != null) tvSpeed.text = speedText
                                        }
                                    }
                                }
                            }
                        }
                        response.close()

                        activity.runOnUiThread {
                            progressBar.progress = 100
                            tvPercent.text       = "100%"
                            tvInfo.text          = "Descarga completa. Abriendo instalador..."
                            tvSpeed.text         = ""
                            dialog.dismiss()
                            install(activity, apk)
                        }
                    } catch (e: Exception) {
                        activity.runOnUiThread {
                            dialog.dismiss()
                            Toast.makeText(activity, "Error al descargar: ${e.message}", Toast.LENGTH_LONG).show()
                        }
                    }
                }
            })
    }

    private fun install(activity: Activity, apk: File) {
        val uri = FileProvider.getUriForFile(activity, "${activity.packageName}.fileprovider", apk)
        activity.startActivity(Intent(Intent.ACTION_INSTALL_PACKAGE).apply {
            data = uri
            flags = Intent.FLAG_GRANT_READ_URI_PERMISSION
            putExtra(Intent.EXTRA_NOT_UNKNOWN_SOURCE, true)
        })
    }
}
