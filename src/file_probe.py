# lector aislado
"""Sondea un Parquet en un proceso aparte: un archivo dañado no puede tumbar el pipeline."""
import json, sys
import pyarrow.parquet as pq

def probe(path, deep=True):
    out = {"opened": False}
    try:
        pf = pq.ParquetFile(path)
        meta = pf.metadata
        try:
            names = list(pf.schema_arrow.names)
        except Exception:
            names = list(pf.schema.names)
        out.update(opened=True, rows_metadata=meta.num_rows, cols_total=meta.num_columns,
                   rg_total=meta.num_row_groups, columns=names)
    except Exception as e:
        out["error"] = f"{type(e).__name__}: {str(e)[:300]}"
        return out
    if not deep or meta.num_rows == 0:
        return out
    col_ok = {n: True for n in names}
    rows_rec = rg_ok = 0
    errs = []
    for i in range(meta.num_row_groups):
        n_rows = meta.row_group(i).num_rows
        try:
            pf.read_row_group(i)
            rows_rec += n_rows
            rg_ok += 1
        except Exception as e:
            errs.append(f"row_group {i}: {type(e).__name__}: {str(e)[:150]}")
            for n in names:
                try:
                    pf.read_row_group(i, columns=[n])
                except Exception:
                    col_ok[n] = False
    out.update(rows_recovered=rows_rec, rg_ok=rg_ok, cols_recovered=sum(col_ok.values()), errors=errs[:3])
    return out

if __name__ == "__main__":
    print(json.dumps(probe(sys.argv[1], deep=(len(sys.argv) < 3 or sys.argv[2] == "1"))))
