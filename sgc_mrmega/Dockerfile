# MR-MEGA test-run worker (MR-MEGA v0.2 + fixP.r under R). Build context is the repo root:
#   docker build -f sgc_mrmega/Dockerfile --build-arg GIT_SHA=$(git rev-parse HEAD) -t sgc-gwas-mrmega:dev .
FROM debian:bookworm-slim AS builder
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl unzip g++ make zlib1g-dev \
    && rm -rf /var/lib/apt/lists/*
# The v0.2 zip has its sources at the zip root (plus a __MACOSX/ folder of resource forks). `make` compiles them
# with one g++ line (-O1 -lz). The download is checked against this hash, so a changed file fails the build.
ARG MRMEGA_SHA256=e91eb5bdba0a398619e6cd98c351ea72d94e09d6f5a1d25bb7da8a66da938ffe
RUN curl -fsSLo /tmp/mrmega.zip https://tools.gi.ut.ee/tools/MR-MEGA_v0.2.zip \
    && echo "$MRMEGA_SHA256  /tmp/mrmega.zip" | sha256sum -c - \
    && unzip -q /tmp/mrmega.zip -d /mrmega \
    && make -C /mrmega

FROM python:3.12-slim-bookworm
WORKDIR /app
# r-base-core provides Rscript for fixP.r; pigz gzips the multi-GB result on several threads; zlib1g is what
# MR-MEGA links against.
RUN apt-get update \
    && apt-get install -y --no-install-recommends zlib1g r-base-core pigz \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /mrmega/MR-MEGA /usr/local/bin/MR-MEGA
# The worker needs stdlib + boto3 + click only; nothing else from the repo is copied (it has no database access).
COPY sgc_mrmega/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY sgc_mrmega /app/sgc_mrmega
# run_mrmega.GIT_SHA_FILE: summary.json's git_sha_image, so a result traces to the commit the image was built from
ARG GIT_SHA=unknown
RUN printf '%s\n' "$GIT_SHA" > /usr/local/share/sgc_mrmega_git_sha.txt
ENV PYTHONPATH=/app
ENTRYPOINT ["python", "-m", "sgc_mrmega.run_mrmega"]
