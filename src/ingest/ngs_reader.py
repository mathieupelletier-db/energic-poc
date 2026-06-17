from __future__ import annotations
import io, sqlite3, tempfile, zipfile, os
import pandas as pd

TABLES = {"measures": "Measures_inspectra", "events": "Events",
          "informations": "Informations"}


class NgsReadError(Exception):
    pass


def read_ngs_bytes(content: bytes) -> dict[str, pd.DataFrame]:
    try:
        with zipfile.ZipFile(io.BytesIO(content)) as z:
            if "MissionData.db" not in z.namelist():
                raise NgsReadError("MissionData.db missing from NGS archive")
            db_bytes = z.read("MissionData.db")
    except zipfile.BadZipFile as e:
        raise NgsReadError(f"not a valid zip: {e}") from e

    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "MissionData.db")
        with open(db_path, "wb") as f:
            f.write(db_bytes)
        try:
            con = sqlite3.connect(db_path)
            out = {}
            for key, table in TABLES.items():
                out[key] = pd.read_sql_query(f"SELECT * FROM {table}", con)
        except Exception as e:
            raise NgsReadError(f"failed reading sqlite tables: {e}") from e
        finally:
            con.close()
    return out
