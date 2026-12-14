#!/usr/bin/env python3
"""
Mevsim Sofrası sayfalarını JavaScript'siz okunur hale getirir.

Her hafta sayfasındaki `const HAFTA = {...}` verisini okuyup başlık, tarif listesi ve
pazar listesini aynı işaretlemeyle doğrudan HTML'e yazar (botlar ve JS kapalı tarayıcılar
içeriği görür). Sayfadaki JavaScript aynı içeriği yeniden çizdiği için davranış değişmez.
/mevsim-sofrasi/ liste sayfasına da hafta kartlarını statik olarak yazar.

Yeni hafta eklendikten sonra repo kökünden çalıştırın:  python3 tools/mevsim_statik.py
Betik tekrar tekrar çalıştırılabilir; her seferinde içeriği yeniler.
Gereken: Python 3.9+ (veri JS nesnesi olarak yazılmış haftalar için ayrıca Node.js).
"""
import html
import json
import os
import re
import subprocess

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MS = os.path.join(KOK, "mevsim-sofrasi")
SITE = "https://handeakiner.com"
e = html.escape
HAFTA_RE = re.compile(r"const HAFTA = (\{[\s\S]*?\n\});")


def hafta_oku(yol):
    h = open(yol, encoding="utf-8").read()
    m = HAFTA_RE.search(h)
    if not m:
        return h, None
    try:
        return h, json.loads(m.group(1))
    except json.JSONDecodeError:
        # bazı haftalarda veri JSON değil, JS nesnesi (tırnaksız anahtarlar): node ile oku
        js = "const HAFTA = " + m.group(1) + "\nprocess.stdout.write(JSON.stringify(HAFTA));"
        out = subprocess.run(["node", "-e", js], capture_output=True, text=True, check=True).stdout
        return h, json.loads(out)


def doldur(h, ac_re, icerik, zorunlu=True):
    """ac_re: (açılış)(eski içerik)(kapanış) gruplu desen. Şablonda olmayan alan zorunlu değilse atlanır."""
    yeni, n = re.subn(ac_re, lambda m: m.group(1) + icerik + m.group(3), h, count=1)
    if n != 1 and zorunlu:
        raise ValueError(f"desen bulunamadı: {ac_re}")
    return yeni


def head_ekle(h, aciklama, url):
    h = re.sub(r'\n<meta name="description"[^>]*>|\n<link rel="canonical"[^>]*>', "", h)
    return h.replace("</title>", f'</title>\n<meta name="description" content="{e(aciklama)}">\n<link rel="canonical" href="{url}">', 1)


def hafta_sayfasi(no, yol):
    h, H = hafta_oku(yol)
    if not H:
        print(f"  {no}: HAFTA verisi yok, atlandı")
        return None
    lejant = "".join(f'<div class="lej"><b>{i + 1:02d}</b><span>{e(t)}</span></div>' for i, t in enumerate(H["tarifler"]))
    bolum = "".join(
        f'\n  <section>\n    <div class="bh"><h2>{e(b["ad"])}</h2><i></i></div>\n    <ul>'
        + "".join(
            f'\n      <li onclick="isaretle(this)">\n        <span class="kt"></span>\n'
            f'        <span class="ad">{e(u["i"])}{"<small>" + e(u["not"]) + "</small>" if u.get("not") else ""}</span>\n'
            f'        <span class="ol">{e(u["o"])}</span>\n'
            f'        <span class="no">{" ".join(f"{n:02d}" for n in u["t"])}</span>\n      </li>'
            for u in b["urunler"])
        + "</ul>\n  </section>"
        for b in H["bolumler"])
    h = doldur(h, r'(<h1 id="baslik">)([\s\S]*?)(</h1>)', e(H["baslik"]))
    h = doldur(h, r'(<div class="alt" id="altbaslik">)([\s\S]*?)(</div>)', e(H.get("altBaslik", "")), zorunlu=False)
    h = doldur(h, r'(<div class="lejant" id="lejant">)([\s\S]*?)(</div>\s*</header>)', lejant + "\n  ")
    h = doldur(h, r'(<div class="bolumler" id="bolumler">)([\s\S]*?)(</div>\s*<footer>)', bolum + "\n")
    h = doldur(h, r'(<div class="dipnot" id="dipnot">)([\s\S]*?)(</div>)', e(H.get("dipnot", "")), zorunlu=False)
    h = doldur(h, r'(<div class="adres" id="adres">)([\s\S]*?)(</div>)', e(H.get("adres", "")), zorunlu=False)
    aciklama = (f"Mevsim Sofrası {no}: {H['baslik']}. Hande Akıner'in bu haftaki beş tarifi "
                f"({', '.join(H['tarifler'])}) için ölçüleriyle pazar listesi.")
    h = head_ekle(h, aciklama, f"{SITE}/mevsim-sofrasi/{no}/")
    open(yol, "w", encoding="utf-8").write(h)
    return H


def kart(no, H):
    tarifler = "".join(f"<li>{e(t)}</li>" for t in H.get("tarifler", []))
    mevsim = f'<span class="hafta-mevsim">{e(H["mevsim"])}</span>' if H.get("mevsim") else ""
    return (f'\n                <a class="hafta-card" href="{no}/">'
            f'\n                    <div class="hafta-top"><span class="hafta-etiket">Hafta {no}</span>{mevsim}</div>'
            f'\n                    <h3 class="hafta-baslik">{e(H.get("baslik") or "Pazar Listesi")}</h3>'
            f'\n                    <p class="hafta-alt">{e(H.get("altBaslik", ""))}</p>'
            f'\n                    <ul class="hafta-tarifler">{tarifler}</ul>'
            f'\n                    <span class="hafta-link">Listeyi Aç</span>'
            f'\n                </a>')


def main():
    idx = os.path.join(MS, "index.html")
    ih = open(idx, encoding="utf-8").read()
    m = re.search(r"^\s*const HAFTALAR = (\[[^\]]*\]);", ih, re.M)
    haftalar = json.loads(m.group(1))
    kartlar = []
    for no in haftalar:
        yol = os.path.join(MS, no, "index.html")
        if not os.path.isfile(yol):
            print(f"  {no}: klasör yok, atlandı")
            continue
        H = hafta_sayfasi(no, yol)
        if H:
            kartlar.append(kart(no, H))
    ih = doldur(ih, r'(<div class="haftalar-grid" id="haftalarGrid">)([\s\S]*?)(</div>\s*<p class="durum")', "".join(kartlar) + "\n            ")
    ih = doldur(ih, r'(<p class="durum" id="durum">)([\s\S]*?)(</p>)', "")
    ih = re.sub(r'\n\s*<link rel="canonical"[^>]*>', "", ih)
    ih = ih.replace("</title>", '</title>\n    <link rel="canonical" href="https://handeakiner.com/mevsim-sofrasi/">', 1)
    open(idx, "w", encoding="utf-8").write(ih)
    print(f"Mevsim Sofrası: {len(kartlar)} hafta sayfası ve liste sayfası güncellendi.")


if __name__ == "__main__":
    main()
