"""Teste: hora de cada arquivo na pasta do dia. Só lê."""
import os, re, time, requests
from bs4 import BeautifulSoup
B = "https://inlabs.in.gov.br"
s = requests.Session()
s.post(f"{B}/logar.php", timeout=(10, 60), data={"email": os.environ["INLABS_EMAIL"], "password": os.environ["INLABS_SENHA"]})
for d in os.environ["DATAS"].split(","):
    r = s.get(f"{B}/index.php?p={d}", timeout=(10, 60), headers={"origem": "736372697074"})
    for tr in BeautifulSoup(r.text, "html.parser").find_all("tr"):
        c = [x.get_text(" ", strip=True) for x in tr.find_all(["td", "th"])]
        if any(x.startswith(d) for x in c): print(d, c[:4])
    time.sleep(1)
