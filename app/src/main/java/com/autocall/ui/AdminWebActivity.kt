package com.autocall.ui

import android.annotation.SuppressLint
import android.os.Bundle
import android.webkit.CookieManager
import android.webkit.WebResourceRequest
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import androidx.appcompat.app.AppCompatActivity
import com.autocall.R

class AdminWebActivity : AppCompatActivity() {

    companion object {
        const val EXTRA_TAB = "tab"
    }

    private lateinit var webView: WebView
    private lateinit var panelUrl: String
    private var lastStopTime = 0L
    private val SESSION_TIMEOUT_MS = 15 * 60 * 1000L // 15 minutos

    @SuppressLint("SetJavaScriptEnabled")
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContentView(R.layout.activity_admin_web)

        webView = findViewById(R.id.webView)

        webView.settings.apply {
            javaScriptEnabled    = true
            domStorageEnabled    = true
            useWideViewPort      = true
            loadWithOverviewMode = true
            cacheMode            = WebSettings.LOAD_NO_CACHE
        }
        webView.clearCache(true)

        CookieManager.getInstance().apply {
            setAcceptCookie(true)
            setAcceptThirdPartyCookies(webView, true)
        }

        webView.webViewClient = object : WebViewClient() {
            override fun shouldOverrideUrlLoading(view: WebView, request: WebResourceRequest): Boolean {
                view.loadUrl(request.url.toString())
                return true
            }
        }

        val tab = intent.getStringExtra(EXTRA_TAB) ?: "historial"
        panelUrl = "http://79.110.49.170:9090/admin-panel?tab=$tab"
        webView.loadUrl(panelUrl)

        // Botón ← del UI: vuelve al inicio del panel limpiando el historial
        findViewById<android.view.View>(R.id.btnWebBack).setOnClickListener {
            webView.clearHistory()
            webView.loadUrl(panelUrl)
        }
    }

    override fun onResume() {
        super.onResume()
        webView.onResume()
        webView.resumeTimers()   // reanuda setInterval/setTimeout pausados por Android

        // Auto-logout si lleva más de 15 min en segundo plano
        if (lastStopTime > 0 && System.currentTimeMillis() - lastStopTime > SESSION_TIMEOUT_MS) {
            CookieManager.getInstance().removeAllCookies(null)
            CookieManager.getInstance().flush()
            webView.clearHistory()
            webView.loadUrl(panelUrl)
            lastStopTime = 0L
        }
    }

    override fun onStop() {
        super.onStop()
        lastStopTime = System.currentTimeMillis()
    }

    override fun onPause() {
        super.onPause()
        webView.onPause()
    }

    @Deprecated("Deprecated in Java")
    override fun onBackPressed() {
        // Botón físico de Android: cierra el panel directamente, sin recorrer el historial
        super.onBackPressed()
    }
}
