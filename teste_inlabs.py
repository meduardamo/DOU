"""Teste do INLABS: login e download do XML do DOU. Não grava planilha nem manda email."""
import collections
import io
import os
import re
import time
import zipfile

import requests

B = "https://inlabs.in.gov.br"
s = requests.Session()
r = s.post(f"{B}/logar.php", timeout=(10, 60),
           data={"email": os.environ["INLABS_EMAIL"], "password": os.environ["INLABS_SENHA"]},
           headers={"Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"})
ok = bool(s.cookies.get("inlabs_session_cookie"))
print("login:", r.status_code, "cookie:", ok)
if not ok:
    raise SystemExit("login não funcionou")

mostrou = 0
for data in os.environ["DATAS"].split(","):
    d = data.strip()
    for sec in ("DO1", "DO2", "DO3", "DO1E", "DO2E", "DO3E"):
        try:
            r = s.get(f"{B}/index.php?p={d}&dl={d}-{sec}.zip", timeout=(10, 180),
                      headers={"origem": "736372697074"})
            if r.status_code != 200 or r.content[:2] != b"PK":
                print(d, sec, "status", r.status_code, "sem zip,", len(r.content), "bytes")
                continue
            os.makedirs("zips", exist_ok=True); open(f"zips/{d}-{sec}.zip","wb").write(r.content)
            z = zipfile.ZipFile(io.BytesIO(r.content))
            xs = [n for n in z.namelist() if n.lower().endswith(".xml")]
            ext = collections.Counter(n.rsplit(".", 1)[-1].lower() for n in z.namelist())
            txt = [z.read(n).decode("utf-8", "replace") for n in xs]
            ids = {m.group(1) for t in txt for m in [re.search(r'idMateria="(\d+)"', t)] if m}
            print(d, sec, f"{len(r.content)/1e6:.1f} MB", dict(ext), "idMateria distintos:", len(ids))
            if mostrou < 2 and xs:
                mostrou += 1
                print("--- amostra", xs[0]); print(txt[0][:3000]); print("--- fim")
        except Exception as e:
            print(d, sec, "erro", type(e).__name__)
        time.sleep(2)
