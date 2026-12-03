FROM us-central1-docker.pkg.dev/amp-prod-0/amp-orb/amp-orb:latest
USER user
RUN curl -fsSL https://ampcode.com/install.sh | bash \
    && mkdir -p /home/user/.config/amp /home/user/.amp \
    && ([ -f /home/user/.config/amp/settings.json ] || printf '{}\n' > /home/user/.config/amp/settings.json) \
    && amp_ver="$(/home/user/.amp/bin/amp --version 2>/dev/null | awk '{print $1}' || true)" \
    && ([ -z "$amp_ver" ] || printf 'template %s\n' "$amp_ver" > /home/user/.amp/prepared-headless-release)
