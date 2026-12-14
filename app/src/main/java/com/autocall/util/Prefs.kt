package com.autocall.util

import android.content.Context
import android.content.SharedPreferences

object Prefs {
    private const val NAME = "autocall_prefs"
    private const val KEY_ROLE         = "device_role"
    private const val KEY_CODE_A       = "pair_code_a"   // generado por Dispositivo A
    private const val KEY_CODE_B       = "pair_code_b"   // introducido por Dispositivo B
    private const val KEY_CODE_LEGACY  = "pair_code"     // clave antigua (migración)
    private const val KEY_UUID         = "device_uuid"   // UUID permanente del dispositivo
    private const val KEY_RECEIVER_ON  = "receiver_enabled"
    private const val KEY_FLOATING_ON  = "floating_enabled"
    private const val KEY_ADMIN_PIN    = "admin_pin"
    private const val KEY_AUTO_SPEAKER = "auto_speaker"
    private const val KEY_AUTO_MUTE    = "auto_mute"

    private fun prefs(ctx: Context): SharedPreferences =
        ctx.getSharedPreferences(NAME, Context.MODE_PRIVATE)

    // ── Rol ───────────────────────────────────────────────────────────────────

    fun setRole(ctx: Context, role: String) =
        prefs(ctx).edit().putString(KEY_ROLE, role).apply()

    fun getRole(ctx: Context): String? =
        prefs(ctx).getString(KEY_ROLE, null)

    // ── Código Dispositivo A (generado automáticamente) ───────────────────────

    fun setCodeA(ctx: Context, code: String) =
        prefs(ctx).edit().putString(KEY_CODE_A, code).apply()

    fun getCodeA(ctx: Context): String? {
        val stored = prefs(ctx).getString(KEY_CODE_A, null)
        if (!stored.isNullOrEmpty()) return stored
        // Migración desde clave antigua si el rol era A
        val legacy = prefs(ctx).getString(KEY_CODE_LEGACY, null)
        if (!legacy.isNullOrEmpty() && getRole(ctx) == "A") {
            setCodeA(ctx, legacy)
            return legacy
        }
        return null
    }

    // ── Código Dispositivo B (introducido manualmente por el usuario) ──────────

    fun setCodeB(ctx: Context, code: String) =
        prefs(ctx).edit().putString(KEY_CODE_B, code).apply()

    fun clearCodeB(ctx: Context) =
        prefs(ctx).edit().remove(KEY_CODE_B).apply()

    fun getCodeB(ctx: Context): String? {
        val stored = prefs(ctx).getString(KEY_CODE_B, null)
        if (!stored.isNullOrEmpty()) return stored
        // Migración desde clave antigua si el rol era B
        val legacy = prefs(ctx).getString(KEY_CODE_LEGACY, null)
        if (!legacy.isNullOrEmpty() && getRole(ctx) == "B") {
            setCodeB(ctx, legacy)
            return legacy
        }
        return null
    }

    // ── getCode() genérico: devuelve el código correcto según el rol ──────────
    // Usado por los servicios (FloatingButtonService, CallReceiverService)

    fun getCode(ctx: Context): String? = when (getRole(ctx)) {
        "A" -> getCodeA(ctx)
        "B" -> getCodeB(ctx)
        else -> null
    }

    // ── Opciones de audio automático (Dispositivo B) ──────────────────────────

    fun isAutoSpeakerEnabled(ctx: Context) =
        prefs(ctx).getBoolean(KEY_AUTO_SPEAKER, true)

    fun setAutoSpeaker(ctx: Context, on: Boolean) =
        prefs(ctx).edit().putBoolean(KEY_AUTO_SPEAKER, on).apply()

    fun isAutoMuteEnabled(ctx: Context) =
        prefs(ctx).getBoolean(KEY_AUTO_MUTE, true)

    fun setAutoMute(ctx: Context, on: Boolean) =
        prefs(ctx).edit().putBoolean(KEY_AUTO_MUTE, on).apply()

    // ── PIN de administrador ──────────────────────────────────────────────────

    fun getAdminPin(ctx: Context): String =
        prefs(ctx).getString(KEY_ADMIN_PIN, "1312") ?: "1312"

    fun setAdminPin(ctx: Context, pin: String) =
        prefs(ctx).edit().putString(KEY_ADMIN_PIN, pin).apply()

    // ── Estado de switches ────────────────────────────────────────────────────

    fun setReceiverEnabled(ctx: Context, on: Boolean) =
        prefs(ctx).edit().putBoolean(KEY_RECEIVER_ON, on).apply()

    fun isReceiverEnabled(ctx: Context) =
        prefs(ctx).getBoolean(KEY_RECEIVER_ON, false)

    fun setFloatingEnabled(ctx: Context, on: Boolean) =
        prefs(ctx).edit().putBoolean(KEY_FLOATING_ON, on).apply()

    fun isFloatingEnabled(ctx: Context) =
        prefs(ctx).getBoolean(KEY_FLOATING_ON, false)

    fun isConfigured(ctx: Context) =
        !getRole(ctx).isNullOrEmpty() && getCode(ctx) != null

    // ── Telegram DOX ─────────────────────────────────────────────────────────

    fun getTgBotToken(ctx: Context): String = prefs(ctx).getString("tg_bot_token", "") ?: ""
    fun setTgBotToken(ctx: Context, v: String) = prefs(ctx).edit().putString("tg_bot_token", v).apply()

    fun getTgChatId(ctx: Context): String = prefs(ctx).getString("tg_chat_id", "") ?: ""
    fun setTgChatId(ctx: Context, v: String) = prefs(ctx).edit().putString("tg_chat_id", v).apply()

    // ── Bloqueo de código B ───────────────────────────────────────────────────

    fun isCodeLocked(ctx: Context): Boolean = prefs(ctx).getBoolean("code_locked", false)
    fun setCodeLocked(ctx: Context, locked: Boolean) =
        prefs(ctx).edit().putBoolean("code_locked", locked).apply()

    // ── Llamada en curso (persiste ante reinicios del servicio) ──────────────

    fun saveCallInProgress(ctx: Context, num: String, code: String, answerMs: Long) =
        prefs(ctx).edit()
            .putString("cip_num",       num)
            .putString("cip_code",      code)
            .putLong(  "cip_answer_ms", answerMs)
            .apply()

    fun getCallInProgressNum(ctx: Context): String = prefs(ctx).getString("cip_num", "") ?: ""
    fun getCallInProgressCode(ctx: Context): String = prefs(ctx).getString("cip_code", "") ?: ""
    fun getCallInProgressAnswerMs(ctx: Context): Long = prefs(ctx).getLong("cip_answer_ms", 0L)

    fun clearCallInProgress(ctx: Context) =
        prefs(ctx).edit()
            .remove("cip_num")
            .remove("cip_code")
            .remove("cip_answer_ms")
            .apply()

    // ── Última llamada lanzada (sobrevive reinicios entre launchCall y OFFHOOK) ─

    fun saveLastCall(ctx: Context, num: String, code: String, startMs: Long) =
        prefs(ctx).edit()
            .putString("lc_num",     num)
            .putString("lc_code",    code)
            .putLong(  "lc_startms", startMs)
            .apply()

    fun getLastCallNum(ctx: Context): String = prefs(ctx).getString("lc_num", "") ?: ""
    fun getLastCallCode(ctx: Context): String = prefs(ctx).getString("lc_code", "") ?: ""
    fun getLastCallStartMs(ctx: Context): Long = prefs(ctx).getLong("lc_startms", 0L)

    fun clearLastCall(ctx: Context) =
        prefs(ctx).edit()
            .remove("lc_num")
            .remove("lc_code")
            .remove("lc_startms")
            .apply()

    // ── UUID permanente del dispositivo (se genera una sola vez) ─────────────

    fun getUuid(ctx: Context): String {
        val stored = prefs(ctx).getString(KEY_UUID, null)
        if (!stored.isNullOrEmpty()) return stored
        val newUuid = java.util.UUID.randomUUID().toString()
        prefs(ctx).edit().putString(KEY_UUID, newUuid).apply()
        return newUuid
    }
}
