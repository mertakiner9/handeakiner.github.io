#!/usr/bin/env python3
"""
handeakiner.com — statik tarif sayfası üretici.

Ne yapar:
  * tools/tarif_listesi.json'daki 'uretilen' tarifler için recipes.csv'deki Instagram
    caption'ından /tarif/<slug>/index.html üretir (malzeme, adım, Recipe JSON-LD).
  * /tarif/index.html (tüm tarif sayfalarının düz listesi),
  * tarif/sayfalar.js (arşiv kartlarını tarif sayfasına bağlamak için),
  * sitemap.xml ve llms.txt'nin tarif bölümünü yeniden yazar.

Kural: caption'da olmayan bilgi (porsiyon, süre, kategori vb.) eklenmez.

Kullanım (repo kökünden):  python3 tools/tarif_sayfalari_uret.py
Gereken: Python 3.9+, pandas.
"""
import html
import json
import os
import re
import sys
from datetime import datetime

import pandas as pd

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(KOK, "tools"))
from caption_ayristir import ayristir  # noqa: E402

SITE = "https://handeakiner.com"
e = html.escape
GENEL_ETIKET = {"handeninsofrası", "reklam", "yemektarifleri", "yemektarifi", "tarif", "tarifler"}


def sc_cikar(link):
    mm = re.search(r"/(?:p|reel|tv)/([A-Za-z0-9_-]+)", str(link or ""))
    return mm.group(1) if mm else None


def tarih_iso(t):
    try:
        return datetime.strptime(str(t).strip(), "%d.%m.%Y").strftime("%Y-%m-%d")
    except ValueError:
        return None


AYLAR = ["Ocak", "Şubat", "Mart", "Nisan", "Mayıs", "Haziran", "Temmuz", "Ağustos", "Eylül", "Ekim", "Kasım", "Aralık"]


def tarih_tr(iso):
    if not iso:
        return ""
    y, a, g = iso.split("-")
    return f"{int(g)} {AYLAR[int(a) - 1]} {y}"


def kesik_mi(caption):
    c = str(caption or "").rstrip()
    if len(c) < 2100:
        return False
    son = [s.strip() for s in c.replace("⏎", "\n").split("\n") if s.strip()]
    return bool(son) and not son[-1].startswith("#") and not re.search(r"[.!…)😍❤️🤍💚]$", son[-1])


def aciklama_uret(baslik, giris):
    for g in giris:
        ilk = re.split(r"(?<=[.!?…])\s", g)[0].strip()
        if 25 <= len(ilk) <= 150:
            return f"Hande Akıner'in {baslik.lower()} tarifi, ölçüleriyle: “{ilk}”"
    return f"Hande Akıner'in {baslik.lower()} tarifi: malzemeler ölçüleriyle, adım adım hazırlanışı ve tarifin Instagram videosu."


CSS = """
  :root{--zemin:#FAF8F3;--murekkep:#29251F;--soluk:#9A9286;--kutu:#C8C2B8;--cizgi:#E0DBD1;--vurgu:#B4552C}
  *{box-sizing:border-box}
  body{margin:0;background:var(--zemin);color:var(--murekkep);font:400 19px/1.6 "EB Garamond",Georgia,serif}
  .sarma{max-width:720px;margin:0 auto;padding:32px 16px 64px}
  .ust{font:500 12px/1 Jost,sans-serif;letter-spacing:.14em;text-transform:uppercase;color:var(--soluk)}
  .ust a{color:inherit;text-decoration:none}
  h1{font:600 clamp(36px,7vw,54px)/1.05 "Cormorant Garamond",serif;margin:14px 0 10px}
  .giris{font-style:italic;color:#4a443b;margin:0 0 18px}
  .bilgi{display:flex;flex-wrap:wrap;gap:8px 22px;font:400 13px/1.4 Jost,sans-serif;color:var(--soluk);border-top:1px solid var(--cizgi);border-bottom:1px solid var(--cizgi);padding:12px 0;margin-bottom:24px}
  .bilgi b{color:var(--murekkep);font-weight:500}
  figure{margin:0 0 28px}
  figure img{width:100%;height:auto;display:block;border-radius:2px;background:var(--cizgi);aspect-ratio:4/5;object-fit:cover}
  h2{font:600 28px/1.2 "Cormorant Garamond",serif;margin:34px 0 10px}
  h3{font:500 12px/1 Jost,sans-serif;letter-spacing:.14em;text-transform:uppercase;color:var(--soluk);margin:22px 0 8px}
  ul.malzeme{list-style:none;padding:0;margin:0}
  ul.malzeme li{padding:7px 0;border-bottom:1px solid var(--cizgi)}
  ol.adim{padding:0;margin:0;list-style:none;counter-reset:a}
  ol.adim li{counter-increment:a;position:relative;padding:0 0 16px 44px}
  ol.adim li::before{content:counter(a);position:absolute;left:0;top:2px;font:500 14px/1 Jost,sans-serif;color:var(--vurgu);border:1px solid var(--kutu);width:28px;height:28px;border-radius:50%;display:grid;place-items:center}
  ul.notlar{padding-left:20px}
  .not{background:#fff;border:1px solid var(--cizgi);padding:16px 18px;margin:28px 0;font-size:17px}
  .kaynak{font:400 14px/1.6 Jost,sans-serif;color:var(--soluk);margin-top:36px;border-top:1px solid var(--cizgi);padding-top:16px}
  .kaynak a{color:var(--murekkep)}
  .liste a{color:var(--murekkep)}
  .liste li{padding:4px 0}
"""

FONT = ('<link rel="preconnect" href="https://fonts.googleapis.com">\n'
        '<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>\n'
        '<link href="https://fonts.googleapis.com/css2?family=Cormorant+Garamond:wght@600&family=EB+Garamond:ital,wght@0,400;1,400&family=Jost:wght@400;500&display=swap" rel="stylesheet">')


def sayfa_uret(t, satir, a):
    url = f"{SITE}/tarif/{t['slug']}/"
    sc = t["sc"]
    gorsel = str(satir["Görsel URL"] or "")
    if not gorsel.startswith("images/"):
        gorsel = f"images/reel_{sc}.jpg"
    gorsel_abs = f"{SITE}/{gorsel}"
    iso = tarih_iso(satir["Tarih"])
    aciklama = aciklama_uret(t["baslik"], a["giris"])
    etiketler = [h for h in dict.fromkeys(a["hashtags"]) if h.lower() not in GENEL_ETIKET][:6]

    malzeme_ld = []
    for g in a["gruplar"]:
        on = (g["ad"] + ": ") if g["ad"] else ""
        malzeme_ld += [on + s for s in g["satir"]]
    ld = {
        "@context": "https://schema.org",
        "@type": "Recipe",
        "name": t["baslik"],
        "url": url,
        "image": [gorsel_abs],
        "author": {"@type": "Person", "name": "Hande Akıner", "url": SITE + "/",
                   "jobTitle": "Şef, Tarif Geliştirici ve Food Stylist",
                   "sameAs": ["https://www.instagram.com/handeakiner/"]},
        "description": aciklama,
        "recipeIngredient": malzeme_ld,
        "recipeInstructions": [{"@type": "HowToStep", "text": s} for s in a["adimlar"]],
        "isBasedOn": satir["Link"],
    }
    if iso:
        ld["datePublished"] = iso
    if etiketler:
        ld["keywords"] = ", ".join(etiketler)

    p = []
    p.append(f"""<!doctype html>
<html lang="tr">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{e(t['baslik'])} Tarifi — Hande Akıner</title>
<meta name="description" content="{e(aciklama)}">
<link rel="canonical" href="{url}">
<meta property="og:type" content="article">
<meta property="og:title" content="{e(t['baslik'])} — Hande Akıner">
<meta property="og:description" content="{e(aciklama)}">
<meta property="og:url" content="{url}">
<meta property="og:image" content="{gorsel_abs}">
{FONT}
<script type="application/ld+json">
{json.dumps(ld, ensure_ascii=False, indent=2)}
</script>
<style>{CSS}</style>
</head>
<body>
<main class="sarma">
  <div class="ust"><a href="{SITE}/">Hande Akıner</a> · <a href="{SITE}/tarif/">Tarifler</a></div>

  <h1>{e(t['baslik'])}</h1>""")
    if a["giris"]:
        p.append('  <p class="giris">“' + e(" ".join(a["giris"])) + '”</p>')
    if iso:
        p.append(f'  <div class="bilgi"><span>Yayın: <b>{tarih_tr(iso)}</b></span><span>Kaynak: <b>@handeakiner</b></span></div>')
    p.append(f'  <figure><img src="/{e(gorsel)}" alt="{e(t["baslik"])} — Hande Akıner" loading="eager"></figure>')
    p.append("  <h2>Malzemeler</h2>")
    for g in a["gruplar"]:
        if g["ad"]:
            p.append(f"  <h3>{e(g['ad'])}</h3>")
        p.append('  <ul class="malzeme">\n' + "\n".join(f"    <li>{e(s)}</li>" for s in g["satir"]) + "\n  </ul>")
    p.append("  <h2>Hazırlanışı</h2>")
    p.append('  <ol class="adim">\n' + "\n".join(f"    <li>{e(s)}</li>" for s in a["adimlar"]) + "\n  </ol>")
    if a["notlar"]:
        p.append("  <h2>Hande'nin notları</h2>")
        p.append('  <ul class="notlar">\n' + "\n".join(f"    <li>{e(s)}</li>" for s in a["notlar"]) + "\n  </ul>")
    if t.get("kaydetme_bin", 0) >= 1:
        p.append(f'  <div class="not">Bu tarif Instagram\'da <b>{t["kaydetme_bin"]} binden fazla kez kaydedildi</b>.</div>')
    p.append("  <p>Afiyet olsun.</p>")
    p.append(f"""  <div class="kaynak">
    Tarifin videosu: <a href="{e(satir['Link'])}" rel="noopener">Instagram'da izle</a><br>
    Hande Akıner — şef, tarif geliştirici ve food stylist · <a href="https://www.instagram.com/handeakiner/" rel="noopener">@handeakiner</a> · <a href="{SITE}/tarif/">Tüm tarifler</a> · <a href="{SITE}/mevsim-sofrasi/">Mevsim Sofrası</a>
  </div>
</main>
</body>
</html>
""")
    return "\n".join(p)


def tarif_index(sayfalar):
    satirlar = "\n".join(f'    <li><a href="/tarif/{s}/">{e(b)}</a></li>' for s, b in sorted(sayfalar, key=lambda x: x[1]))
    return f"""<!doctype html>
<html lang="tr">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Tarifler — Hande Akıner</title>
<meta name="description" content="Hande Akıner'in ölçüleriyle, adım adım tarifleri: zeytinyağlılar, enginar yemekleri, börekler, mezeler ve tatlılar.">
<link rel="canonical" href="{SITE}/tarif/">
{FONT}
<style>{CSS}</style>
</head>
<body>
<main class="sarma">
  <div class="ust"><a href="{SITE}/">Hande Akıner</a> · Tarifler</div>
  <h1>Tarifler</h1>
  <p class="giris">Instagram'da en çok kaydedilen tariflerim, ölçüleriyle ve adım adım. Tüm arşiv için <a href="{SITE}/#recipes">Tarif Arşivi</a>'ne bakabilirsiniz.</p>
  <ul class="liste">
{satirlar}
  </ul>
  <div class="kaynak"><a href="{SITE}/mevsim/kasim/">Kasım mutfağı</a> · <a href="{SITE}/mevsim/ekim/">Ekim mutfağı</a> · <a href="{SITE}/mevsim-sofrasi/">Mevsim Sofrası</a> · <a href="{SITE}/food-styling/">Food styling</a></div>
</main>
</body>
</html>
"""


def main():
    cfg = json.load(open(os.path.join(KOK, "tools", "tarif_listesi.json"), encoding="utf-8"))
    df = pd.read_csv(os.path.join(KOK, "recipes.csv"), sep=";", encoding="utf-8-sig", dtype=str).fillna("")
    df["sc"] = df["Link"].map(sc_cikar)
    by_sc = {r.sc: r for r in df.itertuples(index=False) if r.sc}
    cols = list(df.columns)

    sayfalar, eslesme, kesikler, hatalar, llms = [], {}, [], [], []
    for t in cfg["elle"]:
        sayfalar.append((t["slug"], t["baslik"]))
        for sc in t["sc_listesi"]:
            eslesme[sc] = f"/tarif/{t['slug']}/"

    for t in cfg["uretilen"]:
        r = by_sc.get(t["sc"])
        if r is None:
            hatalar.append(f"{t['sc']}: recipes.csv'de yok")
            continue
        satir = dict(zip(cols, r))
        a = ayristir(satir["Açıklama"])
        if not a or len(a["gruplar"]) == 0 or len(a["adimlar"]) < 2:
            hatalar.append(f"{t['sc']} ({t['baslik']}): malzeme/adım ayrıştırılamadı")
            continue
        for g in a["gruplar"]:  # tarif adı malzeme satırına karışmışsa at
            g["satir"] = [x for x in g["satir"] if x.casefold() != t["baslik"].casefold()]
        a["gruplar"] = [g for g in a["gruplar"] if g["satir"]]
        if a["blok_sayisi"] > 1:
            hatalar.append(f"{t['sc']} ({t['baslik']}): caption'da birden fazla tarif var, yalnızca ilki alındı")
        if kesik_mi(satir["Açıklama"]):
            kesikler.append(f"{t['sc']} ({t['baslik']})")
        klasor = os.path.join(KOK, "tarif", t["slug"])
        os.makedirs(klasor, exist_ok=True)
        with open(os.path.join(klasor, "index.html"), "w", encoding="utf-8") as f:
            f.write(sayfa_uret(t, satir, a))
        sayfalar.append((t["slug"], t["baslik"]))
        for sc in [t["sc"]] + t.get("diger_paylasimlar", []):
            eslesme[sc] = f"/tarif/{t['slug']}/"
        ozet = f"{len(sum((g['satir'] for g in a['gruplar']), []))} malzeme, {len(a['adimlar'])} adım"
        if t.get("kaydetme_bin", 0) >= 1:
            ozet += f"; Instagram'da {t['kaydetme_bin']} binden fazla kez kaydedildi"
        llms.append(f"- [{t['baslik']}]({SITE}/tarif/{t['slug']}/): {ozet}.")

    with open(os.path.join(KOK, "tarif", "index.html"), "w", encoding="utf-8") as f:
        f.write(tarif_index(sayfalar))
    with open(os.path.join(KOK, "tarif", "sayfalar.js"), "w", encoding="utf-8") as f:
        f.write("// tools/tarif_sayfalari_uret.py üretir — elle düzenlemeyin.\n"
                "window.TARIF_SAYFALARI = " + json.dumps(eslesme, ensure_ascii=False, indent=1, sort_keys=True) + ";\n")

    # sitemap
    url = [f"{SITE}/", f"{SITE}/tarif/", f"{SITE}/mevsim-sofrasi/"]
    ms = os.path.join(KOK, "mevsim-sofrasi")
    url += [f"{SITE}/mevsim-sofrasi/{d}/" for d in sorted(os.listdir(ms), reverse=True)
            if os.path.isfile(os.path.join(ms, d, "index.html"))]
    url += [f"{SITE}/tarif/{s}/" for s, _ in sayfalar]
    mv = os.path.join(KOK, "mevsim")
    if os.path.isdir(mv):
        url += [f"{SITE}/mevsim/{d}/" for d in sorted(os.listdir(mv)) if os.path.isfile(os.path.join(mv, d, "index.html"))]
    if os.path.isfile(os.path.join(KOK, "food-styling", "index.html")):
        url.append(f"{SITE}/food-styling/")
    with open(os.path.join(KOK, "sitemap.xml"), "w", encoding="utf-8") as f:
        f.write('<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n')
        f.write("".join(f"  <url><loc>{u}</loc></url>\n" for u in url))
        f.write("</urlset>\n")

    # llms.txt — "## Tarifler" bölümünün sonuna üretilenleri yaz (işaretler arasını yenile)
    lp = os.path.join(KOK, "llms.txt")
    if os.path.isfile(lp):
        txt = open(lp, encoding="utf-8").read()
        blok = "<!-- uretilen-tarifler:bas -->\n" + "\n".join(llms) + "\n<!-- uretilen-tarifler:son -->"
        if "<!-- uretilen-tarifler:bas -->" in txt:
            txt = re.sub(r"<!-- uretilen-tarifler:bas -->.*?<!-- uretilen-tarifler:son -->", lambda _: blok, txt, flags=re.S)
        else:
            txt = txt.replace("\n## Mevsim rehberleri", "\n" + blok + "\n- [Tüm tarifler](" + SITE + "/tarif/): Tarif sayfalarının listesi.\n\n## Mevsim rehberleri", 1)
        open(lp, "w", encoding="utf-8").write(txt)

    print(f"{len(sayfalar)} tarif sayfası (üretilen: {len(llms)}), sitemap'te {len(url)} adres.")
    for h in hatalar:
        print("UYARI:", h)
    if kesikler:
        print("Caption'ı 2.200 karakter sınırında kesik olabilecekler (Hande'ye gösterilecek):")
        for k in kesikler:
            print("  -", k)


if __name__ == "__main__":
    main()
