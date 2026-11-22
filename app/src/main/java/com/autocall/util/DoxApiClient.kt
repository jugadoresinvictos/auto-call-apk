package com.autocall.util

import android.os.Handler
import android.os.Looper
import okhttp3.OkHttpClient
import okhttp3.Request
import org.json.JSONObject
import java.util.Calendar
import java.util.concurrent.TimeUnit

// ── Response types ───────────────────────────────────────────────────────────

sealed class DoxResponse {
    data class Full(val result: DoxResult) : DoxResponse()
    data class RawLines(val lines: List<String>) : DoxResponse()
    object NotFound : DoxResponse()
    data class Error(val message: String) : DoxResponse()
}

data class DoxResult(
    val nombre: String,
    val dni: String,
    val fechaDisplay: String,
    val edad: Int,
    val direccion: String,
    val emails: List<String>,
    val telefonos: List<String>,
    val ibans: List<String>,
    val convivientes: List<DoxConviviente>
)

data class DoxConviviente(
    val nombre: String,
    val anio: String,
    val parentesco: String
)

// ── Client ───────────────────────────────────────────────────────────────────

object DoxApiClient {

    private const val BASE_URL = "http://80.47.14.79"
    private const val AUTH    = "Bearer bearlover"

    private val http = OkHttpClient.Builder()
        .connectTimeout(10, TimeUnit.SECONDS)
        .readTimeout(15, TimeUnit.SECONDS)
        .build()

    private val mainHandler = Handler(Looper.getMainLooper())

    fun query(phoneNumber: String, onResponse: (DoxResponse) -> Unit) {
        Thread {
            val result = runCatching {
                // 1. Try full DOX endpoint
                val full = tryFullDox(phoneNumber)
                if (full != null) return@runCatching DoxResponse.Full(full)

                // 2. Fallback to raw search
                val lines = tryRawSearch(phoneNumber)
                if (!lines.isNullOrEmpty()) return@runCatching DoxResponse.RawLines(lines)

                DoxResponse.NotFound
            }.getOrElse { e ->
                DoxResponse.Error(e.message ?: "Error desconocido")
            }

            mainHandler.post { onResponse(result) }
        }.start()
    }

    // ── /secretapidox ────────────────────────────────────────────────────────

    private fun tryFullDox(phone: String): DoxResult? {
        val req = Request.Builder()
            .url("$BASE_URL/secretapidox?q=${phone.trim()}")
            .header("Authorization", AUTH)
            .get()
            .build()

        val body = http.newCall(req).execute().use { resp ->
            if (!resp.isSuccessful) return null
            resp.body?.string() ?: return null
        }

        return parseFullDox(body)
    }

    private fun parseFullDox(body: String): DoxResult? {
        return try {
            val root    = JSONObject(body)
            val persona = root.optJSONObject("persona") ?: return null

            val nombre   = persona.optString("nombre", "").trim()
            val dni      = persona.optString("dni", "").trim()
            val fechaNac = persona.optString("fecha_nac", "").trim()
            val dir      = persona.optString("direccion", "").trim()

            val edad         = calcEdad(fechaNac)
            val fechaDisplay = formatFecha(fechaNac)

            // busqueda.datos
            val busqueda = persona.optJSONObject("busqueda")
            val datos    = busqueda?.optJSONObject("datos")

            val emails    = jsonArrayToList(datos?.optJSONArray("emails"))
            val telefonos = jsonArrayToList(datos?.optJSONArray("telefonos"))
            val ibans     = jsonArrayToList(datos?.optJSONArray("ibans"))

            // convivientes
            val convArr = root.optJSONArray("convivientes")
            val convs = mutableListOf<DoxConviviente>()
            if (convArr != null) {
                for (i in 0 until convArr.length()) {
                    val c = convArr.optJSONObject(i) ?: continue
                    val cnombre     = c.optString("nombre", "").trim()
                    val cfecha      = c.optString("fecha_nac", "").trim()
                    val cparentesco = c.optString("parentesco", "").trim()
                    if (cnombre.isNotEmpty()) {
                        convs.add(DoxConviviente(
                            nombre      = cnombre,
                            anio        = if (cfecha.length >= 4) cfecha.substring(0, 4) else cfecha,
                            parentesco  = cparentesco
                        ))
                    }
                }
            }

            if (nombre.isEmpty()) return null

            DoxResult(
                nombre      = nombre,
                dni         = dni,
                fechaDisplay = fechaDisplay,
                edad        = edad,
                direccion   = dir,
                emails      = emails,
                telefonos   = telefonos,
                ibans       = ibans,
                convivientes = convs
            )
        } catch (_: Exception) {
            null
        }
    }

    // ── /secretapibuscar ─────────────────────────────────────────────────────

    private fun tryRawSearch(phone: String): List<String>? {
        val req = Request.Builder()
            .url("$BASE_URL/secretapibuscar?q=${phone.trim()}")
            .header("Authorization", AUTH)
            .get()
            .build()

        val body = http.newCall(req).execute().use { resp ->
            if (!resp.isSuccessful) return null
            resp.body?.string() ?: return null
        }

        if (body.isBlank()) return null

        // Try to parse as JSON array of strings, otherwise split by newlines
        return try {
            val arr = org.json.JSONArray(body)
            val list = mutableListOf<String>()
            for (i in 0 until arr.length()) {
                val s = arr.optString(i, "").trim()
                if (s.isNotEmpty()) list.add(s)
            }
            if (list.isNotEmpty()) list else null
        } catch (_: Exception) {
            val lines = body.lines().map { it.trim() }.filter { it.isNotEmpty() }
            if (lines.isNotEmpty()) lines else null
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private fun calcEdad(fnac: String): Int {
        if (fnac.length < 8) return 0
        return try {
            val year  = fnac.substring(0, 4).toInt()
            val month = fnac.substring(4, 6).toInt()
            val day   = fnac.substring(6, 8).toInt()
            val now   = Calendar.getInstance()
            var age   = now.get(Calendar.YEAR) - year
            if (now.get(Calendar.MONTH) + 1 < month ||
                (now.get(Calendar.MONTH) + 1 == month && now.get(Calendar.DAY_OF_MONTH) < day)) {
                age--
            }
            if (age < 0 || age > 130) 0 else age
        } catch (_: Exception) { 0 }
    }

    private fun formatFecha(fnac: String): String {
        if (fnac.length < 8) return fnac
        return try {
            val y = fnac.substring(0, 4)
            val m = fnac.substring(4, 6)
            val d = fnac.substring(6, 8)
            "$d/$m/$y"
        } catch (_: Exception) { fnac }
    }

    private fun jsonArrayToList(arr: org.json.JSONArray?): List<String> {
        if (arr == null) return emptyList()
        val list = mutableListOf<String>()
        for (i in 0 until arr.length()) {
            val s = arr.optString(i, "").trim()
            if (s.isNotEmpty()) list.add(s)
        }
        return list
    }
}
