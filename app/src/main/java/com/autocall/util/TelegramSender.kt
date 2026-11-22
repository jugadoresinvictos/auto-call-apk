package com.autocall.util

import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONObject
import java.util.concurrent.TimeUnit

object TelegramSender {

    private val http = OkHttpClient.Builder()
        .connectTimeout(10, TimeUnit.SECONDS)
        .readTimeout(15, TimeUnit.SECONDS)
        .build()

    // Proxy a través del servidor APK (el móvil puede no llegar a Telegram directamente)
    private const val PROXY_URL = "http://79.110.49.170:9090/tg-send"

    fun send(
        botToken: String,
        chatId: String,
        text: String,
        onSuccess: (() -> Unit)? = null,
        onError: ((String) -> Unit)? = null
    ) {
        if (botToken.isBlank() || chatId.isBlank()) {
            onError?.invoke("Token o Chat ID vacío")
            return
        }
        Thread {
            runCatching {
                val body = JSONObject().apply {
                    put("token",   botToken)
                    put("chat_id", chatId)
                    put("text",    text)
                }.toString().toRequestBody("application/json".toMediaType())
                val req = Request.Builder()
                    .url(PROXY_URL)
                    .post(body)
                    .build()
                val resp = http.newCall(req).execute()
                val respBody = resp.body?.string()
                resp.close()
                if (resp.isSuccessful) {
                    val json = org.json.JSONObject(respBody ?: "{}")
                    if (json.optBoolean("ok", false)) {
                        onSuccess?.invoke()
                    } else {
                        onError?.invoke(json.optString("error", "Error del servidor"))
                    }
                } else {
                    onError?.invoke("HTTP ${resp.code}: ${respBody?.take(200)}")
                }
            }.onFailure { e -> onError?.invoke(e.message ?: "Error desconocido") }
        }.start()
    }

    fun sendTest(
        botToken: String,
        chatId: String,
        onSuccess: () -> Unit,
        onError: (String) -> Unit
    ) = send(
        botToken, chatId,
        "AutoCall - prueba de conexion OK",
        onSuccess, onError
    )

    fun buildDoxMessage(phoneNumber: String, response: DoxResponse): String {
        val sb = StringBuilder()
        sb.append("DOX: $phoneNumber\n\n")
        when (response) {
            is DoxResponse.Full -> {
                val r = response.result
                sb.append("${r.nombre}\n")
                if (r.dni.isNotEmpty()) sb.append("DNI: ${r.dni}\n")
                if (r.edad > 0) {
                    sb.append("Edad: ${r.edad} anios")
                    if (r.fechaDisplay.isNotEmpty()) sb.append(" (${r.fechaDisplay})")
                    sb.append("\n")
                }
                if (r.direccion.isNotEmpty()) sb.append("Direccion: ${r.direccion}\n")
                if (r.telefonos.isNotEmpty()) sb.append("Telefonos: ${r.telefonos.joinToString(", ")}\n")
                if (r.emails.isNotEmpty())    sb.append("Email: ${r.emails.joinToString(", ")}\n")
                if (r.ibans.isNotEmpty())     sb.append("IBAN: ${r.ibans.joinToString(", ")}\n")
                if (r.convivientes.isNotEmpty()) {
                    sb.append("\nConvivientes:\n")
                    for (c in r.convivientes) {
                        sb.append("- ${c.nombre}")
                        if (c.anio.isNotEmpty()) sb.append(" (${c.anio})")
                        if (c.parentesco.isNotEmpty()) sb.append(" - ${c.parentesco}")
                        sb.append("\n")
                    }
                }
            }
            is DoxResponse.RawLines -> {
                sb.append("${response.lines.size} resultados\n\n")
                response.lines.take(20).forEach { sb.append("$it\n") }
                if (response.lines.size > 20) sb.append("... +${response.lines.size - 20} mas\n")
            }
            is DoxResponse.NotFound -> sb.append("Sin informacion disponible.")
            is DoxResponse.Error    -> sb.append("Error: ${response.message}")
        }
        return sb.toString().take(4096)
    }
}
