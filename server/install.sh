#!/bin/bash
# ============================================================
# AutoCall — Script de instalación para Ubuntu 22.04/24.04
# Uso: sudo bash install.sh
# ============================================================
set -e

INSTALL_DIR="/opt/apk-server"
SERVICE_USER="ubuntu"

echo "=== AutoCall Install ==="
echo "Directorio: $INSTALL_DIR"
echo ""

# 1 — Dependencias del sistema
echo "[1/6] Instalando dependencias..."
apt-get update -qq
apt-get install -y python3 python3-pip python3-venv ufw

# 2 — Directorio de instalación
echo "[2/6] Creando directorio $INSTALL_DIR..."
mkdir -p "$INSTALL_DIR"
cp -r ./* "$INSTALL_DIR/"
chown -R "$SERVICE_USER":"$SERVICE_USER" "$INSTALL_DIR"

# 3 — Entorno virtual Python
echo "[3/6] Creando entorno virtual..."
python3 -m venv "$INSTALL_DIR/venv"
"$INSTALL_DIR/venv/bin/pip" install --quiet --upgrade pip
"$INSTALL_DIR/venv/bin/pip" install --quiet -r "$INSTALL_DIR/requirements.txt"

# 4 — Instalar servicios systemd
echo "[4/6] Instalando servicios systemd..."
cp "$INSTALL_DIR/autocall.service"         /etc/systemd/system/
cp "$INSTALL_DIR/autocall-backup.service"  /etc/systemd/system/
cp "$INSTALL_DIR/autocall-backup.timer"    /etc/systemd/system/
systemctl daemon-reload
systemctl enable autocall.service
systemctl enable autocall-backup.timer
systemctl start  autocall.service
systemctl start  autocall-backup.timer

# 5 — Firewall
echo "[5/6] Configurando firewall (puerto 9090)..."
ufw allow 9090/tcp || true
ufw --force enable || true

# 6 — Verificar
echo "[6/6] Verificando..."
sleep 2
systemctl is-active autocall.service && echo "  ✓ Servidor corriendo" || echo "  ✗ Error en servidor"
systemctl is-active autocall-backup.timer && echo "  ✓ Timer backup activo" || echo "  ✗ Error en timer"

echo ""
echo "=== Instalación completa ==="
echo "Panel:       http://<IP_SERVIDOR>:9090"
echo "Admin:       Jugador / @123Undostres"
echo "Logs:        journalctl -u autocall -f"
echo "Backup log:  $INSTALL_DIR/backup.log"
echo ""
echo "Para cambiar IP del servidor edita: $INSTALL_DIR/serve.py"
