# One image for the four tenant pods and the load generator.
# DATA=synthetic -> a synthetic bundle is generated during the build (pipeline test, no real data needed)
# DATA=real      -> data/real_bundle.npz (exported from Colab) is used
FROM python:3.12-slim
ARG DATA=synthetic
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PYTHONMALLOC=malloc
WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY ids ./ids
COPY data ./data
RUN if [ "$DATA" = "real" ]; then \
        test -f data/real_bundle.npz || { echo "data/real_bundle.npz is missing (export it from Colab)"; exit 1; }; \
        cp data/real_bundle.npz data/bundle.npz; \
    else \
        python -m ids.make_synthetic_bundle --out data/bundle.npz; \
    fi \
 && rm -f data/real_bundle.npz \
 && python -m ids.train_base --bundle data/bundle.npz --out models
EXPOSE 8000
CMD ["python", "-m", "uvicorn", "ids.server:app", "--host", "0.0.0.0", "--port", "8000", "--log-level", "warning"]
