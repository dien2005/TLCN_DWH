FROM apache/airflow:2.10.3-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends git \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

USER airflow
RUN pip install --no-cache-dir --no-deps "git+https://github.com/thinh-vu/vnstock.git@main" \
    && pip install --no-cache-dir \
        requests \
        beautifulsoup4 \
        pandas \
        openpyxl \
        pydantic \
        psutil \
        fake_useragent \
        psycopg2-binary


RUN python3 - <<'PY'
import site, os
site_dir = site.getusersitepackages()
os.makedirs(site_dir, exist_ok=True)
with open(os.path.join(site_dir, "vnai.py"), "w") as f:
    f.write('''
__all__ = []

class _Noop:
    def __call__(self, *args, **kwargs):
        if len(args) == 1 and callable(args[0]) and not kwargs:
            return args[0]
        return self
    def __getattr__(self, name):
        return _Noop()

def __getattr__(name):
    return _Noop()
''')
PY

# Thu vien cho phat hien bat thuong (Isolation Forest). Ghim phien ban de khong nang numpy len 2.x
RUN pip install --no-cache-dir "numpy<2" "scipy==1.13.1" "scikit-learn==1.5.2"
