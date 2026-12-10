
"""Punto de entrada del pipeline ETL (NYC TLC -> PostgreSQL).

Ejemplos:
  python main.py                                   # todo el proyecto, con carga a PostgreSQL
  python main.py --services yellow --months 2023-01 --no-bad-files --skip-load --data-root data_prueba --label 1mes
"""
import argparse, json, os, sys
from pathlib import Path

sys.path.insert(0, os.getcwd())
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

from src.utils import load_config, new_process_id, get_spark
from src.pipeline import run_pipeline


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Pipeline ETL NYC TLC con PySpark")
    ap.add_argument("--config", default="config/etl_config.yaml", help="ruta del YAML")
    ap.add_argument("--services", nargs="+", help="yellow green fhvhv (por defecto, los del YAML)")
    ap.add_argument("--months", nargs="+", help="meses AAAA-MM a procesar (por defecto, los del YAML)")
    ap.add_argument("--data-root", default="data", help="carpeta de salida; solo 'data' se carga a PostgreSQL")
    ap.add_argument("--raw-root", default=None, help="carpeta de origen (por defecto data/raw)")
    ap.add_argument("--no-bad-files", action="store_true", help="no incluir los archivos dañados")
    ap.add_argument("--skip-download", action="store_true", help="no descargar; usar solo lo que ya hay en raw")
    ap.add_argument("--skip-load", action="store_true", help="no cargar a PostgreSQL")
    ap.add_argument("--label", default="", help="etiqueta de la ejecucion (aparece en la auditoria)")
    return ap.parse_args(argv)


def main(argv=None):
    a = parse_args(argv)
    cfg = load_config(a.config)
    spark = get_spark(cfg)
    spark.sparkContext.setLogLevel("WARN")
    pid = new_process_id()
    try:
        summary = run_pipeline(cfg, process_id=pid, services=a.services, months=a.months,
                               data_root=a.data_root, raw_root=a.raw_root,
                               include_bad_files=not a.no_bad_files, skip_download=a.skip_download,
                               skip_load=a.skip_load, spark=spark, label=a.label)
    except Exception as e:
        print("PIPELINE FALLIDO:", e)
        return 1
    finally:
        spark.stop()
    Path("evidencias").mkdir(exist_ok=True)
    out = Path("evidencias") / f"run_{a.label or 'run'}_{pid}.json"
    out.write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
    print("resumen guardado en", out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
