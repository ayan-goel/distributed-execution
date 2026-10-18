FROM python:3.12-slim-bookworm@sha256:34386ef0cb081344d7ec1c103ba398e6e9f64e9ab3a1509accc92a4e24a07258 AS dependencies

# A single model must stay inside its one-CPU reservation, including native pools.
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
WORKDIR /app
COPY requirements.lock ./
RUN python -m pip install --disable-pip-version-check --no-cache-dir \
    --only-binary=:all: --require-hashes --index-url https://pypi.org/simple -r requirements.lock

FROM dependencies AS runtime
COPY evaluate.py export_data.py ./
USER 65532:65532
ENTRYPOINT ["python", "/app/evaluate.py"]
