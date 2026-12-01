"""Teste: listagem da pasta e resposta de seção inexistente. Só lê."""
import os, re, requests
B = "https://inlabs.in.gov.br"
s = requests.Session()
s.post(f"{B}/logar.php", timeout=(10, 60), data={"email": os.environ["INLABS_EMAIL"], "password": os.environ["INLABS_SENHA"]})
print("cookie", bool(s.cookies.get("inlabs_session_cookie")))
for d in ("2026-11-25", "2026-11-28", "2026-11-30", "2026-12-01", "2026-12-02"):
    r = s.get(f"{B}/index.php?p={d}", timeout=(10, 60), headers={"origem": "736372697074"})
    t = re.sub(r"<[^>]+>", " ", r.text); t = re.sub(r"\s+", " ", t)
    print("==", d, r.status_code, len(r.content), t[-900:] if len(t) > 900 else t)
    print(sorted(set(re.findall(d + r"-DO\w+\.zip", r.text))))
r = s.get(f"{B}/index.php?p=2026-11-25&dl=2026-11-25-DO1E.zip", timeout=(10, 60), headers={"origem": "736372697074"})
print("== inexistente", r.status_code, r.headers.get("content-type"), r.text)
r = s.get(f"{B}/index.php?p=2026-12-02&dl=2026-12-02-DO1.zip", timeout=(10, 60), headers={"origem": "736372697074"})
print("== dia futuro", r.status_code, r.headers.get("content-type"), r.text[:400])
