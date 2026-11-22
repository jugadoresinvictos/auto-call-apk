package com.autocall.receiver

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import com.autocall.service.CallReceiverService
import com.autocall.service.FloatingButtonService
import com.autocall.util.Prefs

class BootReceiver : BroadcastReceiver() {
    override fun onReceive(context: Context, intent: Intent?) {
        if (!Prefs.isConfigured(context)) return
        when (Prefs.getRole(context)) {
            "A" -> FloatingButtonService.start(context)
            "B" -> CallReceiverService.start(context)
        }
    }
}
