package com.autocall.service

import android.accessibilityservice.AccessibilityService
import android.accessibilityservice.GestureDescription
import android.content.Context
import android.graphics.Path
import android.graphics.Rect
import android.media.AudioManager
import android.os.Build
import android.os.Handler
import android.os.Looper
import android.view.accessibility.AccessibilityEvent
import android.view.accessibility.AccessibilityNodeInfo
import com.autocall.util.PhoneNumberExtractor

class AutoCallAccessibilityService : AccessibilityService() {

    companion object {
        var instance: AutoCallAccessibilityService? = null
        @Volatile var pendingAutoSpeaker = false
        @Volatile var pendingAutoCall = false
    }

    private val handler = Handler(Looper.getMainLooper())
    private var speakerCancelRunnable: Runnable? = null
    private var callCancelRunnable: Runnable? = null

    override fun onServiceConnected() {
        instance = this
        if (pendingAutoSpeaker) scheduleSpeakerClick()
        if (pendingAutoCall) scheduleCallClick()
    }
    override fun onInterrupt() {}
    override fun onUnbind(intent: android.content.Intent?): Boolean {
        instance = null
        return super.onUnbind(intent)
    }

    override fun onAccessibilityEvent(event: AccessibilityEvent?) {
        val type = event?.eventType ?: return
        if (type != AccessibilityEvent.TYPE_WINDOW_STATE_CHANGED &&
            type != AccessibilityEvent.TYPE_WINDOW_CONTENT_CHANGED) return

        if (pendingAutoCall) {
            if (clickCallButton()) {
                pendingAutoCall = false
                callCancelRunnable?.let { handler.removeCallbacks(it) }
            }
        }

        if (pendingAutoSpeaker) {
            @Suppress("DEPRECATION")
            val am = getSystemService(Context.AUDIO_SERVICE) as AudioManager
            if (am.isSpeakerphoneOn) {
                pendingAutoSpeaker = false
                speakerCancelRunnable?.let { handler.removeCallbacks(it) }
            } else if (clickSpeakerButton()) {
                pendingAutoSpeaker = false
                speakerCancelRunnable?.let { handler.removeCallbacks(it) }
            }
        }
    }

    fun scheduleCallClick() {
        pendingAutoCall = true
        callCancelRunnable?.let { handler.removeCallbacks(it) }
        // Intentos proactivos con retardo creciente (el evento puede llegar tarde)
        for (delay in longArrayOf(300L, 700L, 1200L, 2000L, 3500L)) {
            handler.postDelayed({
                if (pendingAutoCall && clickCallButton()) {
                    pendingAutoCall = false
                    callCancelRunnable?.let { handler.removeCallbacks(it) }
                }
            }, delay)
        }
        callCancelRunnable = Runnable { pendingAutoCall = false }
        handler.postDelayed(callCancelRunnable!!, 10_000L)
    }

    private fun clickCallButton(): Boolean {
        return try {
            // Paso 1: búsqueda por texto/contentDescription en todas las ventanas
            for (window in getWindows()) {
                val root = window.root ?: continue
                val found = clickCallInTree(root)
                root.recycle()
                if (found) return true
            }
            val root = rootInActiveWindow
            if (root != null) {
                val found = clickCallInTree(root)
                root.recycle()
                if (found) return true
            }
            // Paso 2: botón grande sin texto en el tercio inferior de la pantalla
            if (clickLargeButtonInDialer()) return true
            // Paso 3: gesto de toque en la posición típica del botón verde de llamar
            tapCallButtonPosition()
        } catch (_: Exception) { false }
    }

    private fun clickCallInTree(node: AccessibilityNodeInfo?): Boolean {
        if (node == null) return false
        if (node.isClickable) {
            val desc = node.contentDescription?.toString()?.lowercase(java.util.Locale.US) ?: ""
            val text = node.text?.toString()?.lowercase(java.util.Locale.US) ?: ""
            val viewId = node.viewIdResourceName?.lowercase(java.util.Locale.US) ?: ""
            val combined = "$desc $text $viewId"
            val isCallBtn = (combined.contains("call") || combined.contains("llam") ||
                    combined.contains("dial") || combined.contains("marcar") ||
                    combined.contains("phone") || combined.contains("telefon") ||
                    combined.contains("iniciar") || combined.contains("start"))
                    && !combined.contains("end") && !combined.contains("colgar")
                    && !combined.contains("hang") && !combined.contains("cancel")
                    && !combined.contains("video") && !combined.contains("reject")
                    && !combined.contains("rechaz")
            if (isCallBtn) {
                node.performAction(AccessibilityNodeInfo.ACTION_CLICK)
                return true
            }
        }
        for (i in 0 until node.childCount) {
            val child = node.getChild(i) ?: continue
            val found = clickCallInTree(child)
            child.recycle()
            if (found) return true
        }
        return false
    }

    // Busca un botón grande (≥48dp) en el tercio inferior de la pantalla que no sea dígito/símbolo
    private fun clickLargeButtonInDialer(): Boolean {
        val root = rootInActiveWindow ?: return false
        return try {
            val dm = resources.displayMetrics
            val screenH = dm.heightPixels
            val minSize = (48 * dm.density).toInt()
            findLargeDialerButton(root, screenH, minSize)
        } finally {
            root.recycle()
        }
    }

    private fun findLargeDialerButton(node: AccessibilityNodeInfo?, screenH: Int, minSize: Int): Boolean {
        if (node == null) return false
        if (node.isClickable) {
            val bounds = Rect()
            node.getBoundsInScreen(bounds)
            val w = bounds.width(); val h = bounds.height()
            if (w >= minSize && h >= minSize && bounds.top > screenH * 0.6f) {
                val text = (node.text?.toString() ?: node.contentDescription?.toString() ?: "").trim()
                // Excluir dígitos (0-9) y símbolos típicos del teclado numérico
                val isDigitOrSymbol = text.length <= 2 && text.matches(Regex("[0-9*#+]+"))
                if (!isDigitOrSymbol) {
                    node.performAction(AccessibilityNodeInfo.ACTION_CLICK)
                    return true
                }
            }
        }
        for (i in 0 until node.childCount) {
            val child = node.getChild(i) ?: continue
            val found = findLargeDialerButton(child, screenH, minSize)
            child.recycle()
            if (found) return true
        }
        return false
    }

    // Gesto de toque en la posición típica del botón verde de llamar en marcadores Android
    private fun tapCallButtonPosition(): Boolean {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.N) return false
        return try {
            val dm = resources.displayMetrics
            val cx = dm.widthPixels / 2f
            val cy = dm.heightPixels * 0.82f
            val path = android.graphics.Path().apply { moveTo(cx, cy) }
            val stroke = android.accessibilityservice.GestureDescription.StrokeDescription(path, 0L, 100L)
            val gesture = android.accessibilityservice.GestureDescription.Builder()
                .addStroke(stroke).build()
            dispatchGesture(gesture, null, null)
            true
        } catch (_: Exception) { false }
    }

    // Activa el altavoz: reactivo (onAccessibilityEvent) + retries proactivos tardíos.
    // Los retries empiezan a los 3s para que la llamada ya esté conectada.
    fun scheduleSpeakerClick() {
        pendingAutoSpeaker = true
        speakerCancelRunnable?.let { handler.removeCallbacks(it) }
        for (delay in longArrayOf(3_000L, 5_000L, 8_000L, 12_000L, 18_000L)) {
            handler.postDelayed({
                if (pendingAutoSpeaker && clickSpeakerButton()) {
                    pendingAutoSpeaker = false
                    speakerCancelRunnable?.let { handler.removeCallbacks(it) }
                }
            }, delay)
        }
        speakerCancelRunnable = Runnable { pendingAutoSpeaker = false }
        handler.postDelayed(speakerCancelRunnable!!, 25_000L)
    }

    // Busca el botón de altavoz SOLO en el árbol de accesibilidad.
    // NO usa fallback por posición — tapSpeakerButtonPosition() siempre devuelve true
    // y causaría que pendingAutoSpeaker se desactivase prematuramente.
    private fun clickSpeakerButton(): Boolean {
        return try {
            for (window in getWindows()) {
                val root = window.root ?: continue
                val found = clickSpeakerInTree(root)
                root.recycle()
                if (found) return true
            }
            val root = rootInActiveWindow
            if (root != null) {
                val found = clickSpeakerInTree(root)
                root.recycle()
                if (found) return true
            }
            false
        } catch (_: Exception) { false }
    }

    private fun clickSpeakerInTree(node: AccessibilityNodeInfo?): Boolean {
        if (node == null) return false
        if (node.isClickable) {
            val desc = node.contentDescription?.toString()?.lowercase(java.util.Locale.US) ?: ""
            val text = node.text?.toString()?.lowercase(java.util.Locale.US) ?: ""
            val resId = node.viewIdResourceName?.lowercase(java.util.Locale.US) ?: ""
            val combined = "$desc $text $resId"
            val isSpeaker = combined.contains("speaker") ||
                    combined.contains("altavoz") ||
                    combined.contains("altoparlante") ||
                    combined.contains("bocina") ||
                    combined.contains("manos libres") ||
                    combined.contains("handsfree") ||
                    combined.contains("hands_free") ||
                    combined.contains("loud") ||
                    combined.contains("lautsprecher") ||
                    combined.contains("parlant") ||
                    combined.contains("audio_route") ||
                    combined.contains("route_speaker")
            if (isSpeaker) {
                val alreadyOn = node.isChecked ||
                        combined.contains(" on") || combined.contains("activado") ||
                        combined.contains("enabled")
                if (!alreadyOn) {
                    node.performAction(AccessibilityNodeInfo.ACTION_CLICK)
                } // si ya está activo, igualmente devolvemos true (éxito)
                return true
            }
        }
        for (i in 0 until node.childCount) {
            val child = node.getChild(i) ?: continue
            val found = clickSpeakerInTree(child)
            child.recycle()
            if (found) return true
        }
        return false
    }

    // Toca la posición del botón de altavoz de CallApp: esquina inferior izquierda.
    private fun tapSpeakerButtonPosition(): Boolean {
        return try {
            val dm = resources.displayMetrics
            val x = dm.widthPixels * 0.21f
            val y = dm.heightPixels * 0.89f
            val path = Path().apply { moveTo(x, y) }
            val stroke = GestureDescription.StrokeDescription(path, 0L, 100L)
            dispatchGesture(GestureDescription.Builder().addStroke(stroke).build(), null, null)
        } catch (_: Exception) { false }
    }

    fun getAllNumbers(touchX: Float, touchY: Float): List<String> {
        val candidates = mutableListOf<Candidate>()
        collectFromAllWindows(candidates)
        if (candidates.isEmpty()) return emptyList()

        // area como desempate: si distSq es igual (ej. el punto cae dentro de varios rects),
        // se prefiere el nodo más pequeño (más específico — el texto exacto, no su contenedor).
        data class Scored(val number: String, val distSq: Float, val area: Int)

        fun edgeDistSq(rect: Rect): Float {
            val dx = when {
                touchX < rect.left  -> rect.left  - touchX
                touchX > rect.right -> touchX - rect.right
                else                -> 0f
            }
            val dy = when {
                touchY < rect.top    -> rect.top    - touchY
                touchY > rect.bottom -> touchY - rect.bottom
                else                 -> 0f
            }
            return dx * dx + dy * dy
        }

        val best = candidates
            .groupBy { it.number }
            .map { (number, items) ->
                val closest = items.minByOrNull { edgeDistSq(it.rect) }!!
                Scored(number, edgeDistSq(closest.rect), closest.rect.width() * closest.rect.height())
            }
            .sortedWith(compareBy({ it.distSq }, { it.area }))

        // Preferir candidatos dentro de ~200px; si no hay ninguno, devolver todos ordenados
        val closeThresholdSq = 200f * 200f
        val close = best.filter { it.distSq <= closeThresholdSq }
        return (if (close.isNotEmpty()) close else best).map { it.number }
    }

    fun getNearestTexts(touchX: Float, touchY: Float): List<String> {
        val candidates = mutableListOf<TextCandidate>()
        collectAllTextFromWindows(candidates)
        if (candidates.isEmpty()) return emptyList()

        data class Scored(val text: String, val distSq: Float, val area: Int)

        fun edgeDistSq(rect: Rect): Float {
            val dx = when {
                touchX < rect.left  -> rect.left  - touchX
                touchX > rect.right -> touchX - rect.right
                else                -> 0f
            }
            val dy = when {
                touchY < rect.top    -> rect.top    - touchY
                touchY > rect.bottom -> touchY - rect.bottom
                else                 -> 0f
            }
            return dx * dx + dy * dy
        }

        val best = candidates
            .filter { it.text.length >= 2 && PhoneNumberExtractor.extractAll(it.text).isEmpty() }
            .groupBy { it.text }
            .map { (text, items) ->
                val closest = items.minByOrNull { edgeDistSq(it.rect) }!!
                Scored(text, edgeDistSq(closest.rect), closest.rect.width() * closest.rect.height())
            }
            .sortedWith(compareBy({ it.distSq }, { it.area }))

        val closeThresholdSq = 250f * 250f
        val close = best.filter { it.distSq <= closeThresholdSq }
        return (if (close.isNotEmpty()) close else best).map { it.text }.take(3)
    }

    private fun collectFromAllWindows(result: MutableList<Candidate>) {
        try {
            var found = false
            for (window in getWindows()) {
                val root = window.root ?: continue
                val before = result.size
                collectNodes(root, result)
                root.recycle()
                if (result.size > before) found = true
            }
            if (found) return
        } catch (_: Exception) {}
        rootInActiveWindow?.let { root ->
            collectNodes(root, result)
            root.recycle()
        }
    }

    private fun collectAllTextFromWindows(result: MutableList<TextCandidate>) {
        try {
            var found = false
            for (window in getWindows()) {
                val root = window.root ?: continue
                val before = result.size
                collectAllText(root, result)
                root.recycle()
                if (result.size > before) found = true
            }
            if (found) return
        } catch (_: Exception) {}
        rootInActiveWindow?.let { root ->
            collectAllText(root, result)
            root.recycle()
        }
    }

    private data class Candidate(val number: String, val rect: Rect)
    private data class TextCandidate(val text: String, val rect: Rect)

    private fun collectNodes(node: AccessibilityNodeInfo?, result: MutableList<Candidate>) {
        if (node == null) return
        val text = node.text?.toString()?.trim()
            ?: node.contentDescription?.toString()?.trim()
        if (!text.isNullOrEmpty()) {
            val numbers = PhoneNumberExtractor.extractAll(text)
            if (numbers.isNotEmpty()) {
                val bounds = Rect()
                node.getBoundsInScreen(bounds)
                if (bounds.width() > 0 && bounds.height() > 0) {
                    for (num in numbers) result.add(Candidate(num, Rect(bounds)))
                }
            }
        }
        for (i in 0 until node.childCount) {
            val child = node.getChild(i)
            collectNodes(child, result)
            child?.recycle()
        }
    }

    private fun collectAllText(node: AccessibilityNodeInfo?, result: MutableList<TextCandidate>) {
        if (node == null) return
        val text = node.text?.toString()?.trim()
            ?: node.contentDescription?.toString()?.trim()
        if (!text.isNullOrEmpty()) {
            val bounds = Rect()
            node.getBoundsInScreen(bounds)
            if (bounds.width() > 0 && bounds.height() > 0) {
                result.add(TextCandidate(text, Rect(bounds)))
            }
        }
        for (i in 0 until node.childCount) {
            val child = node.getChild(i)
            collectAllText(child, result)
            child?.recycle()
        }
    }
}
