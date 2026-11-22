package com.autocall.ui

import android.Manifest
import android.content.Intent
import android.content.pm.PackageManager
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.telecom.TelecomManager
import androidx.appcompat.app.AppCompatActivity
import androidx.core.content.ContextCompat

class CallActivity : AppCompatActivity() {

    companion object {
        const val EXTRA_PHONE = "PHONE_NUMBER"
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        val phone = intent.getStringExtra(EXTRA_PHONE)?.trim()
        if (phone.isNullOrBlank()) { finish(); return }

        if (ContextCompat.checkSelfPermission(this, Manifest.permission.CALL_PHONE)
                == PackageManager.PERMISSION_GRANTED) {

            // 1. placeCall() — llamada directa al sistema, funciona desde Activity siempre
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
                try {
                    (getSystemService(TELECOM_SERVICE) as TelecomManager)
                        .placeCall(Uri.parse("tel:$phone"), Bundle())
                    finish()
                    return
                } catch (_: Exception) {}
            }

            // 2. ACTION_CALL desde Activity context — siempre permitido
            try {
                startActivity(Intent(Intent.ACTION_CALL, Uri.parse("tel:$phone")))
                finish()
                return
            } catch (_: Exception) {}
        }

        // Sin permiso → marcador
        try {
            startActivity(Intent(Intent.ACTION_DIAL, Uri.parse("tel:$phone")))
        } catch (_: Exception) {}
        finish()
    }
}
