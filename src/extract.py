
# extraccion(descarga)
import shutil, subprocess, time
from pathlib import Path
import requests

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"

def download_tlc(service, ym, raw_root, logger, base_url=BASE_URL, retries=3):
    """Descarga un archivo TLC a raw/<servicio>/year=AAAA/month=MM/. Idempotente."""
    year, month = ym.split("-")
    dest_dir = Path(raw_root) / service / f"year={year}" / f"month={month}"
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / f"{service}_tripdata_{ym}.parquet"
    if dest.exists() and dest.stat().st_size > 0:
        logger.info(f"skip (ya existe): {dest.name}")
        return dest, "SKIPPED_EXISTS"
    tmp = dest.with_name(dest.name + ".part")   # evita dejar archivos truncados como si fueran buenos
    url = f"{base_url}/{service}_tripdata_{ym}.parquet"
    for attempt in range(1, retries + 1):
        try:
            with requests.get(url, stream=True, timeout=(10, 120)) as r:
                r.raise_for_status()
                with open(tmp, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024):
                        f.write(chunk)
            tmp.replace(dest)
            logger.info(f"descargado: {dest.name}")
            return dest, "DOWNLOADED"
        except Exception as e:
            logger.error(f"intento {attempt}/{retries} fallo {url}: {e}")
            time.sleep(2 * attempt)
    tmp.unlink(missing_ok=True)
    return None, "DOWNLOAD_FAILED"

def fetch_parquet_testing(raw_root, logger, tmp_dir="data/_tmp_parquet_testing"):
    """Copia los archivos de bad_data de apache/parquet-testing a raw/bad_parquet/."""
    dest = Path(raw_root) / "bad_parquet" / "archivos_provenientes_de_apache_parquet_testing"
    dest.mkdir(parents=True, exist_ok=True)
    tmp = Path(tmp_dir)
    try:
        if not tmp.exists():
            subprocess.run(["git", "clone", "--depth", "1", "--filter=blob:none", "--sparse",
                            "https://github.com/apache/parquet-testing.git", str(tmp)],
                           check=True, capture_output=True, text=True)
            subprocess.run(["git", "-C", str(tmp), "sparse-checkout", "set", "bad_data"],
                           check=True, capture_output=True, text=True)
        copied = []
        for f in sorted((tmp / "bad_data").glob("*")):
            if f.is_file():
                shutil.copy2(f, dest / f.name)
                copied.append(f.name)
        logger.info(f"parquet-testing: {len(copied)} archivos copiados")
        return copied
    except Exception as e:
        logger.error(f"no se pudo obtener parquet-testing: {e}")
        return []

def make_synthetic_bad_files(raw_root, sample_parquet, logger):
    """Archivos dañados SINTÉTICOS para cubrir categorías que bad_data no tenga. Declararlos así en el informe."""
    d = Path(raw_root) / "bad_parquet" / "sinteticos"
    d.mkdir(parents=True, exist_ok=True)
    data = Path(sample_parquet).read_bytes()
    (d / "vacio_0bytes.parquet").write_bytes(b"")
    (d / "truncado_sin_footer.parquet").write_bytes(data[: len(data) // 2])
    (d / "texto_renombrado.parquet").write_text("esto no es un archivo parquet\n", encoding="utf-8")
    corrupt = bytearray(data)
    corrupt[-8:-4] = (10).to_bytes(4, "little")      # longitud de footer falsa, magic bytes intactos
    (d / "footer_corrupto.parquet").write_bytes(bytes(corrupt))
    logger.info("archivos sinteticos creados")
    return sorted(p.name for p in d.iterdir())
