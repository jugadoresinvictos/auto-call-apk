package com.autocall.ui

import android.content.Intent
import android.os.Bundle
import android.view.View
import android.widget.*
import androidx.appcompat.app.AppCompatActivity
import com.autocall.R
import com.autocall.util.Prefs
import java.util.Locale

class SetupActivity : AppCompatActivity() {

    companion object {
        const val EXTRA_ROLE = "DEVICE_ROLE"
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContentView(R.layout.activity_setup)

        val role = intent.getStringExtra(EXTRA_ROLE) ?: "A"
        val titleView = findViewById<TextView>(R.id.tvTitle)
        val descView = findViewById<TextView>(R.id.tvDesc)
        val codeLayout = findViewById<LinearLayout>(R.id.layoutCode)
        val codeView = findViewById<TextView>(R.id.tvCode)
        val codeInputLayout = findViewById<LinearLayout>(R.id.layoutCodeInput)
        val codeInput = findViewById<EditText>(R.id.etCode)
        val btnActivate = findViewById<TextView>(R.id.btnActivate)

        if (role == "A") {
            titleView.text = "Dispositivo A — El que tiene los contactos"
            descView.text = "Este teléfono mostrará el botón flotante. Al tocarlo sobre un número, se llamará desde el otro teléfono."
            codeInputLayout.visibility = View.GONE

            // Generate code and show it (use separate key for A)
            val existing = Prefs.getCodeA(this)
            val code = existing ?: generateCode()
            Prefs.setCodeA(this, code)
            Prefs.setRole(this, "A")
            codeLayout.visibility = View.VISIBLE
            codeView.text = code

            btnActivate.text = "Continuar →"
            btnActivate.setOnClickListener {
                startActivity(Intent(this, PermissionsActivity::class.java))
            }
        } else {
            titleView.text = "Dispositivo B — El que hace las llamadas"
            descView.text = "Este teléfono recibirá los números y llamará automáticamente usando CallApp.\n\nIngresa el código que aparece en el Dispositivo A:"
            codeLayout.visibility = View.GONE
            codeInputLayout.visibility = View.VISIBLE

            btnActivate.text = "Vincular y Continuar →"
            btnActivate.setOnClickListener {
                val code = codeInput.text.toString().trim().uppercase(Locale.US)
                if (code.length < 4) {
                    Toast.makeText(this, "Ingresa el código del Dispositivo A", Toast.LENGTH_SHORT).show()
                    return@setOnClickListener
                }
                Prefs.setCodeB(this, code)
                Prefs.setRole(this, "B")
                startActivity(Intent(this, PermissionsActivity::class.java))
            }
        }
    }

    private fun generateCode(): String {
        val chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
        return (1..6).map { chars.random() }.joinToString("")
    }
}
