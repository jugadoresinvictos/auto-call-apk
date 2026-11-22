# AutoCall — Diseño del Proyecto

**Fecha:** 2026-11-01  
**Autor:** tulaurahernandez077@gmail.com

---

## Intención y por qué

El usuario tiene sus contactos en un dispositivo Android (Dispositivo A) y quiere iniciar llamadas desde un segundo dispositivo Android (Dispositivo B) sin tener que copiar o marcar números manualmente. La solución es un botón flotante en Dispositivo A que detecta números de teléfono visibles en pantalla (WhatsApp, historial de llamadas, etc.) y dispara automáticamente la llamada en Dispositivo B usando CallApp.

---

## Objetivos

- Botón flotante y arrastrable en Dispositivo A que se mantiene visible encima de cualquier app.
- Al posicionar el botón sobre un número visible en pantalla y tocarlo, la app detecta ese número.
- El número se envía en tiempo real a Dispositivo B por internet (funciona desde cualquier lugar).
- Dispositivo B recibe el número y lanza la llamada automáticamente a través de CallApp sin interacción del usuario.

## No-objetivos

- No graba llamadas.
- No gestiona ni sincroniza contactos.
- No programa llamadas con retraso.
- No soporta iOS.

## Anti-objetivos (lo que haría esto un fracaso)

- Que requiera WiFi compartida entre los dos dispositivos.
- Que el usuario tenga que copiar/pegar el número manualmente.
- Que Dispositivo B pida confirmación antes de llamar.

---

## Restricciones

- Ambos dispositivos deben ser Android.
- CallApp debe estar instalado y configurado como marcador predeterminado en Dispositivo B.
- Ambos dispositivos deben tener la app instalada y vinculados a la misma cuenta.
- Ambos dispositivos necesitan conexión a internet.

---

## Arquitectura y decisiones técnicas (a cargo del builder)

| Componente | Tecnología elegida | Razón |
|---|---|---|
| Lenguaje | Kotlin (Android nativo) | Acceso completo a APIs del sistema (Overlay, Accessibility, TelecomManager) |
| Backend relay | Firebase Firestore + FCM | Relay en tiempo real sin servidor propio; FCM para push de alta prioridad |
| Autenticación | Firebase Auth | Vincula los dos dispositivos a la misma cuenta |
| Botón flotante | `SYSTEM_ALERT_WINDOW` + `WindowManager` | Overlay estándar sobre otras apps en Android |
| Detección de número | Android Accessibility Service | Lee el texto visible en pantalla; regex detecta números de teléfono |
| Llamada automática en Dispositivo B | FCM de alta prioridad → full-screen intent → pantalla se enciende → CallApp se abre y llama solo | Cumple restricciones Android 10+; el usuario aceptó que la pantalla se encienda brevemente |

---

## Flujo principal

1. **Dispositivo A**: El usuario abre la app una vez para activar el botón flotante y vincula su cuenta.
2. **Dispositivo A**: El botón flota sobre WhatsApp o historial de llamadas.
3. **Dispositivo A**: El usuario arrastra el botón cerca del número deseado y lo toca.
4. **Dispositivo A**: El Accessibility Service detecta el número de teléfono más cercano al botón en pantalla.
5. **Dispositivo A**: La app envía el número a Firebase Firestore bajo la cuenta del usuario.
6. **Firebase**: FCM envía notificación de alta prioridad a Dispositivo B.
7. **Dispositivo B**: Un Foreground Service recibe la notificación y ejecuta `Intent.ACTION_CALL`.
8. **Dispositivo B**: CallApp (marcador predeterminado) inicia la llamada automáticamente.

---

## Lo que queda para el builder

- Diseño visual del botón flotante (tamaño, icono, comportamiento al arrastrar).
- Manejo de ambigüedad: qué hacer si hay múltiples números visibles en pantalla cerca del botón.
- Flujo de vinculación de dispositivos (cómo se parean Dispositivo A y Dispositivo B en la misma cuenta).
- Implementación del full-screen intent: pantalla se enciende, CallApp aparece y llama (aprobado por el usuario).
- Comportamiento cuando Dispositivo B no tiene conexión a internet en el momento de recibir el número.
