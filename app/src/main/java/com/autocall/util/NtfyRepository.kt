package com.autocall.util

import android.os.Handler
import android.os.Looper
import okhttp3.*
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONObject
import java.io.IOException
import java.net.URLEncoder
import java.util.concurrent.TimeUnit

object NtfyRepository {
    private const val SERVER  = "http://79.110.49.170:9090"
    private const val LOG_URL = "$SERVER/log"
    // Cliente SSE: readTimeout=0 obligatorio para mantener la conexión abierta
    private val client = OkHttpClient.Builder()
        .connectTimeout(10, TimeUnit.SECONDS)
        .readTimeout(0, TimeUnit.SECONDS)
        .writeTimeout(10, TimeUnit.SECONDS)
        .retryOnConnectionFailure(false)
        .build()

    // Cliente rápido para peticiones puntuales (send, log, register)
    private val fastClient = OkHttpClient.Builder()
        .connectTimeout(5, TimeUnit.SECONDS)
        .readTimeout(8, TimeUnit.SECONDS)
        .writeTimeout(8, TimeUnit.SECONDS)
        .retryOnConnectionFailure(false)
        .build()

    fun send(
        code: String,
        phoneNumber: String,
        onSuccess: (() -> Unit)? = null,
        onError: ((String) -> Unit)? = null
    ) {
        val clean = phoneNumber.replace(Regex("[^0-9+]"), "")
        if (clean.replace("+", "").length < 7) {
            onError?.invoke("Número inválido: $phoneNumber")
            return
        }
        val body = "{\"number\":\"$clean\",\"code\":\"$code\"}"
            .toRequestBody("application/json".toMediaTypeOrNull())
        val request = Request.Builder()
            .url("$SERVER/call")
            .post(body)
            .build()
        fastClient.newCall(request).enqueue(object : Callback {
            override fun onFailure(call: Call, e: IOException) {
                onError?.invoke(e.message ?: "Error de conexión")
            }
            override fun onResponse(call: Call, response: Response) {
                val code2 = response.code
                response.close()
                if (code2 in 200..299) {
                    onSuccess?.invoke()
                } else {
                    onError?.invoke("HTTP $code2")
                }
            }
        })
    }

    fun logDuration(number: String, code: String, seconds: Long, retryCount: Int = 3) {
        try {
            val body = "{\"number\":\"$number\",\"code\":\"$code\",\"seconds\":$seconds}"
                .toRequestBody("application/json".toMediaTypeOrNull())
            val req = Request.Builder().url("$SERVER/log-duration").post(body).build()
            fastClient.newCall(req).enqueue(object : Callback {
                override fun onFailure(call: Call, e: IOException) {
                    if (retryCount > 0) {
                        Handler(Looper.getMainLooper()).postDelayed({
                            logDuration(number, code, seconds, retryCount - 1)
                        }, 8_000L)
                    }
                }
                override fun onResponse(call: Call, response: Response) { response.close() }
            })
        } catch (_: Exception) {
            if (retryCount > 0) {
                Handler(Looper.getMainLooper()).postDelayed({
                    logDuration(number, code, seconds, retryCount - 1)
                }, 8_000L)
            }
        }
    }

    private fun logCall(number: String, code: String) {
        try {
            val body = "{\"number\":\"$number\",\"code\":\"$code\"}"
                .toRequestBody("application/json".toMediaTypeOrNull())
            val req = Request.Builder().url(LOG_URL).post(body).build()
            client.newCall(req).enqueue(object : Callback {
                override fun onFailure(call: Call, e: IOException) {}
                override fun onResponse(call: Call, response: Response) { response.close() }
            })
        } catch (_: Exception) {}
    }

    fun subscribeSSE(
        code: String,
        onOpen: (() -> Unit)? = null,
        onNumber: (String) -> Unit,
        onCodeChanged: ((String) -> Unit)? = null,
        onDisconnect: (() -> Unit)? = null
    ): Call {
        val request = Request.Builder()
            .url("$SERVER/call-events?code=$code")
            .addHeader("Accept", "text/event-stream")
            .addHeader("Cache-Control", "no-cache")
            .build()
        val call = client.newCall(request)
        call.enqueue(object : Callback {
            override fun onFailure(call: Call, e: IOException) {
                onDisconnect?.invoke()
            }
            override fun onResponse(call: Call, response: Response) {
                if (!response.isSuccessful) {
                    response.close()
                    onDisconnect?.invoke()
                    return
                }
                onOpen?.invoke()
                try {
                    val source = response.body?.source()
                    if (source == null) { response.close(); onDisconnect?.invoke(); return }
                    while (!call.isCanceled()) {
                        val line = source.readUtf8Line() ?: break
                        if (line.startsWith("data: ")) {
                            val raw = line.removePrefix("data: ").trim()
                            if (raw.startsWith("{")) {
                                try {
                                    val json = JSONObject(raw)
                                    if (json.optString("type") == "code_changed") {
                                        val newCode = json.optString("new_code")
                                        if (newCode.isNotEmpty()) onCodeChanged?.invoke(newCode)
                                    }
                                } catch (_: Exception) {}
                            } else {
                                val cleaned = raw.replace(Regex("[^0-9+]"), "")
                                if (cleaned.replace("+", "").length >= 7) onNumber(cleaned)
                            }
                        }
                    }
                } catch (_: Exception) {}
                response.close()
                onDisconnect?.invoke()
            }
        })
        return call
    }

    fun registerDevice(uuid: String, code: String, onCodeChanged: ((String) -> Unit)? = null) {
        try {
            val body = "{\"uuid\":\"$uuid\",\"code\":\"$code\"}"
                .toRequestBody("application/json".toMediaTypeOrNull())
            val req = Request.Builder().url("$SERVER/device-register").post(body).build()
            fastClient.newCall(req).enqueue(object : Callback {
                override fun onFailure(call: Call, e: IOException) {}
                override fun onResponse(call: Call, response: Response) {
                    try {
                        if (!response.isSuccessful) { response.close(); return }
                        val respBody = response.body?.string() ?: return
                        response.close()
                        val serverCode = JSONObject(respBody).optString("code", "").trim()
                            .uppercase(java.util.Locale.US)
                        if (serverCode.length >= 4 && serverCode != code) {
                            onCodeChanged?.invoke(serverCode)
                        }
                    } catch (_: Exception) {}
                }
            })
        } catch (_: Exception) {}
    }

    fun syncDevice(uuid: String, onNewCode: (String) -> Unit) {
        try {
            val encodedUuid = URLEncoder.encode(uuid, "UTF-8")
            val req = Request.Builder().url("$SERVER/device-sync?uuid=$encodedUuid").build()
            client.newCall(req).enqueue(object : Callback {
                override fun onFailure(call: Call, e: IOException) {}
                override fun onResponse(call: Call, response: Response) {
                    try {
                        if (!response.isSuccessful) { response.close(); return }
                        val body = response.body?.string() ?: return
                        response.close()
                        val code = JSONObject(body).optString("code", "").trim()
                            .uppercase(java.util.Locale.US)
                        if (code.length >= 4) onNewCode(code)
                    } catch (_: Exception) {}
                }
            })
        } catch (_: Exception) {}
    }
}
