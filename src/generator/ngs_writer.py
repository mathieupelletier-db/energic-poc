from __future__ import annotations
import os, sqlite3, tempfile, zipfile


def _create_db(db_path: str, session) -> None:
    con = sqlite3.connect(db_path)
    cur = con.cursor()
    cur.execute("""CREATE TABLE Measures_inspectra (
        ID INTEGER, Latitude_GPS REAL, Longitude_GPS REAL, Altitude_GPS REAL,
        RawConcentration REAL, Timestamp TEXT)""")
    cur.execute("""CREATE TABLE Events (
        event_type TEXT, event_id INTEGER, Latitude_GPS REAL, Longitude_GPS REAL,
        Timestamp TEXT, comment TEXT)""")
    cur.execute("""CREATE TABLE Informations (
        operateur TEXT, equipement TEXT, version TEXT, date_collecte TEXT)""")
    cur.executemany(
        "INSERT INTO Measures_inspectra VALUES (?,?,?,?,?,?)",
        [(m["ID"], m["Latitude_GPS"], m["Longitude_GPS"], m["Altitude_GPS"],
          m["RawConcentration"], m["Timestamp"]) for m in session.measures])
    cur.executemany(
        "INSERT INTO Events VALUES (?,?,?,?,?,?)",
        [(e["event_type"], e["event_id"], e["Latitude_GPS"], e["Longitude_GPS"],
          e["Timestamp"], e["comment"]) for e in session.events])
    i = session.informations
    cur.execute("INSERT INTO Informations VALUES (?,?,?,?)",
                (i["operateur"], i["equipement"], i["version"], i["date_collecte"]))
    con.commit()
    con.close()


def write_ngs(session, out_dir: str) -> str:
    os.makedirs(out_dir, exist_ok=True)
    out_path = os.path.join(out_dir, f"{session.name}.NGS")
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "MissionData.db")
        _create_db(db_path, session)
        with zipfile.ZipFile(out_path, "w", zipfile.ZIP_DEFLATED) as z:
            z.write(db_path, arcname="MissionData.db")
    return out_path
