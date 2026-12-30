#!/usr/bin/env bash
set -euo pipefail

# Bootstrap script for Ubuntu 22.04/24.04 EC2 running distributed_chat.
# Usage:
#   chmod +x deploy/ec2-setup.sh
#   ./deploy/ec2-setup.sh
#
# Prerequisites:
#   - EC2 Security Group allows inbound TCP 22 (your IP), 80, and 443.
#   - Your domain's DNS A record already points to this instance's public IP.
#   - You have set an AWS billing alert before launching.

if ! command -v docker >/dev/null 2>&1; then
  echo "Installing Docker and Docker Compose plugin..."
  sudo apt-get update -y
  sudo apt-get install -y ca-certificates curl gnupg
  sudo install -m 0755 -d /etc/apt/keyrings
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg | sudo gpg --dearmor -o /etc/apt/keyrings/docker.gpg
  sudo chmod a+r /etc/apt/keyrings/docker.gpg
  echo \
    "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu \
    $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | \
    sudo tee /etc/apt/sources.list.d/docker.list >/dev/null
  sudo apt-get update -y
  sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
  sudo usermod -aG docker "$USER"
  echo "Docker installed. If permission denied below, log out/in once and re-run this script."
fi

if [ ! -f .env ]; then
  cp .env.example .env
  echo ""
  echo "Created .env from .env.example."
  echo "Edit .env now with a strong POSTGRES_PASSWORD, matching DATABASE_URL, APP_DOMAIN, and ACME_EMAIL."
  exit 0
fi

# Ensure placeholder values were replaced before launching production TLS.
if grep -qE "change_me_to_a_strong_password|chat\.example\.com|you@example\.com" .env; then
  echo "ERROR: .env still contains placeholder values. Update POSTGRES_PASSWORD, DATABASE_URL, APP_DOMAIN, and ACME_EMAIL first."
  exit 1
fi

set -a
source .env
set +a

echo "Validating docker-compose.prod.yml..."
docker compose -f docker-compose.prod.yml config --quiet

echo "Starting production stack..."
docker compose -f docker-compose.prod.yml up --build -d

echo "Waiting for health check at https://${APP_DOMAIN}/health ..."
for i in $(seq 1 30); do
  if curl -fsS "https://${APP_DOMAIN}/health" >/dev/null 2>&1; then
    echo "Live! Response:"
    curl -fsS "https://${APP_DOMAIN}/health"
    echo ""
    echo "Next: open https://${APP_DOMAIN} in a browser and confirm wss:// connects cleanly."
    exit 0
  fi
  sleep 2
done

echo "Health check did not pass within 60s. Check logs with:"
echo "  docker compose -f docker-compose.prod.yml logs --tail=50"
exit 1
