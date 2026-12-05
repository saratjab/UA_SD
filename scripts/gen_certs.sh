set -euo pipefail

OUT_DIR="${OUT_DIR:-$(cd "$(dirname "$0")/.." && pwd)/secrets/pki}"
DAYS_CA="${DAYS_CA:-825}"
DAYS_SERVER="${DAYS_SERVER:-397}"
mkdir -p "$OUT_DIR"
chmod 700 "$OUT_DIR"
cd "$OUT_DIR"
umask 077

if [[ ! -f ca.key || ! -f ca.crt || "${FORCE_CA:-0}" == "1" ]]; then
  echo "Creating root CA in $OUT_DIR"
  openssl req -x509 -newkey rsa:3072 -sha256 -nodes -days "$DAYS_CA" \
    -keyout ca.key -out ca.crt -subj "/O=WaterManagement SD/CN=WaterManagement Root CA" \
    -extensions v3_ca -config <(cat <<'EOF'
[req]
distinguished_name = dn
[dn]
[v3_ca]
basicConstraints = critical,CA:TRUE,pathlen:0
keyUsage = critical,keyCertSign,cRLSign
subjectKeyIdentifier = hash
EOF
)
else
  echo "Reusing existing root CA in $OUT_DIR (FORCE_CA=1 to replace it)"
fi

san="DNS:localhost,IP:127.0.0.1,DNS:central,DNS:wm-central"
for host in "$@"; do
  if [[ "$host" =~ ^[0-9]+(\.[0-9]+){3}$ ]]; then san+=",IP:$host"; else san+=",DNS:$host"; fi
done

echo "Creating server certificate (SAN: $san)"
openssl req -newkey rsa:2048 -sha256 -nodes -keyout server.key -out server.csr \
  -subj "/O=WaterManagement SD/CN=WM_Central"
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -days "$DAYS_SERVER" -sha256 -out server.crt -extfile <(cat <<EOF
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature,keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = $san
EOF
)
rm -f server.csr
chmod 600 ca.key server.key
chmod 644 ca.crt server.crt
openssl verify -CAfile ca.crt server.crt
echo
echo "Done. Railway variables (paste the file contents):"
echo "  CENTRAL_TLS_CERT_PEM  <- $OUT_DIR/server.crt"
echo "  CENTRAL_TLS_KEY_PEM   <- $OUT_DIR/server.key"
echo "  WM_CA_PEM (stations)  <- $OUT_DIR/ca.crt"
