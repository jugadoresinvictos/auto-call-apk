package com.autocall.util

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.content.Context

object NotificationHelper {
    const val CHANNEL_PERSISTENT = "autocall_persistent"
    // New ID so the channel is recreated fresh with IMPORTANCE_HIGH on reinstall
    const val CHANNEL_CALL = "autocall_call_v2"

    fun createChannels(ctx: Context) {
        val nm = ctx.getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager

        nm.createNotificationChannel(
            NotificationChannel(
                CHANNEL_PERSISTENT,
                "AutoCall Activo",
                NotificationManager.IMPORTANCE_LOW
            ).apply { description = "Servicio en segundo plano" }
        )

        // Canal de llamada con importancia máxima para activar full-screen intent en pantalla bloqueada
        nm.createNotificationChannel(
            NotificationChannel(
                CHANNEL_CALL,
                "Llamada Entrante AutoCall",
                NotificationManager.IMPORTANCE_HIGH
            ).apply {
                description = "Dispara la llamada automática"
                enableVibration(true)
                enableLights(true)
                setBypassDnd(true)
                lockscreenVisibility = Notification.VISIBILITY_PUBLIC
            }
        )
    }
}
