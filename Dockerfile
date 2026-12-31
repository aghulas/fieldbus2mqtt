# The bridge alone: no profile, no address, no account. They come with /config (read-only) and from the Supervisor.
FROM python:3.12-slim-trixie AS build
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY docker/constraints.txt ./
RUN python -m venv /app && /app/bin/pip install --no-cache-dir -c constraints.txt . && /app/bin/pip check \
    && /app/bin/pip freeze --exclude pip | grep -v ' @ ' | while read -r p; do grep -qixF "$p" constraints.txt || { echo "not in constraints.txt: $p"; exit 1; }; done \
    && /app/bin/pip uninstall -y pip

FROM python:3.12-slim-trixie
# tini: first process, passes SIGTERM on so that the bridge says "offline" before it leaves
RUN apt-get update && apt-get install -y --no-install-recommends tini && rm -rf /var/lib/apt/lists/*
COPY --from=build /app /app
COPY docker/run.py /run.py
COPY LICENSE /LICENSE
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/bin/tini", "--", "/app/bin/python", "/run.py"]
