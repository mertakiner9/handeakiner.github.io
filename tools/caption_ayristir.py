"""Instagram caption'ından tarif yapısını çıkarır. Caption'da olmayan hiçbir bilgi eklenmez."""
import re

BIRIM = r"(adet|gr|gram|g|kg|ml|lt|litre|bardağ[ıi]|bardak|kaşığ[ıi]|kaşık|fincan[ıi]?|kase|şişe|diş|demet|bağ|paket|dilim|tutam|avuç|baş|dal|çimdik|dizi|salkım|yaprak|top|kalıp|kutu|kavanoz|tane|parça|küp|cm)"
MIKTAR_RE = re.compile(r"(\d|[½⅓⅔¼¾]|\b(yarım|bir|iki|üç|dört|beş|birkaç|biraz|bol|yeterince|isteğe)\b|" + BIRIM + r"\b)", re.I)
ALT_BASLIK_RE = re.compile(r"^(.{2,40}?)\s*(için)?\s*[;:]\s*$|^(.{2,30}\biçin)\s*$", re.I)
SON_RE = re.compile(r"^afiyet olsun", re.I)


MENTION_RE = re.compile(r"\s*@[\w.]+")


def satirlar(caption):
    t = str(caption or "").replace("\r", "")
    t = t.replace(" ⏎ ", "\n").replace("⏎", "\n")
    return [x.strip() for x in t.split("\n")]


def etiketsiz(s):
    """Satırdaki @hesap etiketlerini atar (malzeme satırlarında üretici/marka etiketi olabiliyor)."""
    return MENTION_RE.sub("", s).strip()


# Instagram'a özgü, sitede anlamsız kalan cümleler (video, hikâye, link, anket, kaydet...)
IG_RE = re.compile(r"\b(video\w*|hikaye\w*|hikâye\w*|link\w*|anket\w*|kaydet\w*|kaydedin\w*|takip ed\w*|yorum\w*|ka[yi]dırın)", re.I)
EMOJI_RE = re.compile(r"[\U0001F000-\U0001FFFF\u2600-\u27BF\u2B00-\u2BFF\uFE0F]")
HARF_RE = re.compile(r"[A-Za-zÇĞİÖŞÜçğıöşü]")


def ig_cumlelerini_at(s):
    """Satırdaki Instagram'a özgü cümleleri (video, link, anket...) çıkarır, kalan cümleleri korur."""
    parca = re.split(r"(?<=[.!?…])\s+", s)
    return " ".join(x for x in parca if not IG_RE.search(x)).strip()


def yazi_mi(s):
    """Hande'nin anlatım satırı olarak sayfaya alınabilir mi?"""
    return bool(s) and not s.startswith("#") and "@" not in s and bool(HARF_RE.search(s)) \
        and not IG_RE.search(s) and "reklam" not in s.lower()


def temiz(s):
    return re.sub(r"\s+", " ", s).strip()


def malzeme_mi(s):
    s = etiketsiz(s or "")
    if not s or s.startswith(("*", "#", "-", "•", "@")):
        return False
    if len(s) > 70 or re.search(r"[.!?…]$", s):
        return False
    w = len(s.split())
    return w <= 9 and bool(MIKTAR_RE.search(s))


def kisa_malzeme_mi(s):
    """Miktarsız kısa malzeme satırı: 'Tuz', 'Zeytinyağı', 'Su'."""
    s = etiketsiz(s or "")
    return bool(s) and len(s.split()) <= 3 and not s.startswith(("*", "#")) \
        and not re.search(r"[.!?…;:]$", s) and bool(HARF_RE.search(s))


def alt_baslik_mi(s):
    if not s or s.startswith("*") or len(s) > 45:
        return False
    return bool(ALT_BASLIK_RE.match(s))


def ayristir(caption):
    L = satirlar(caption)
    n = len(L)
    # ilk malzeme bloğunun başı: ardışık >=2 malzeme satırı
    bloklar = []
    i = 0
    while i < n:
        if malzeme_mi(L[i]) and i + 1 < n and (malzeme_mi(L[i + 1]) or L[i + 1].startswith("(")
                                                or (kisa_malzeme_mi(L[i + 1]) and i + 2 < n
                                                    and (malzeme_mi(L[i + 2]) or kisa_malzeme_mi(L[i + 2])))):
            bloklar.append(i)
            # bloğu atla
            j = i
            while j < n and not L[j].startswith("*") and not SON_RE.match(L[j]):
                j += 1
            # adımları atla
            while j < n and (L[j].startswith("*") or L[j] == ""):
                j += 1
            i = j
        else:
            i += 1
    if not bloklar:
        return None
    bas = bloklar[0]
    # başlık: ilk malzemeden önceki boş olmayan satır (araya "X için;" alt başlığı girebilir)
    k = bas - 1
    while k >= 0 and L[k] == "":
        k -= 1
    ilk_grup = ""
    if k >= 0 and alt_baslik_mi(L[k]):
        ilk_grup = re.sub(r"\s*[;:]\s*$", "", temiz(L[k]))
        bas = k
        k -= 1
        while k >= 0 and L[k] == "":
            k -= 1
    baslik = temiz(L[k]) if k >= 0 else ""
    if not baslik or len(baslik.split()) > 7 or re.search(r"[.!?…]$", baslik) or malzeme_mi(baslik):
        baslik_satiri = None
        baslik = ""
        giris_son = bas
    else:
        baslik_satiri = k
        giris_son = k
    giris = [ig_cumlelerini_at(temiz(x)) for x in L[:giris_son]]
    giris = [x for x in giris if yazi_mi(x)]

    # malzemeler + alt başlıklar
    gruplar = [{"ad": "", "satir": []}]
    j = bas
    while j < n and not L[j].startswith("*") and not SON_RE.match(L[j]):
        s = temiz(L[j])
        if s and not s.startswith("#"):
            if alt_baslik_mi(s) and not malzeme_mi(s):
                gruplar.append({"ad": re.sub(r"\s*[;:]\s*$", "", s), "satir": []})
            elif s.startswith("(") and gruplar[-1]["satir"]:
                gruplar[-1]["satir"][-1] += " " + s
            else:
                s = etiketsiz(s)
                if s:
                    gruplar[-1]["satir"].append(s)
        j += 1
    # malzeme satırı olmayanları ayıkla: emojili satırlar (giriş cümlesi, "Hazırlık👇") atılır,
    # rakamsız uzun satırlar (açıklama cümlesi) nota taşınır
    ek_notlar = []
    for g in gruplar:
        if g["ad"].replace("İ", "i").replace("I", "ı").casefold() in ("önemli", "not", "notlar", "ek bilgi", "püf noktası", "ipucu"):
            ek_notlar += g["satir"]  # "ÖNEMLİ:" gibi başlıklı bloklar malzeme değil, nottur
            g["satir"] = []
            continue
        yeni = []
        for x in g["satir"]:
            if EMOJI_RE.search(x):
                continue
            if len(x.split()) > 10 and not re.search(r"\d|[½⅓⅔¼¾]", x):
                ek_notlar.append(x)
                continue
            yeni.append(x)
        g["satir"] = yeni
    gruplar = [g for g in gruplar if g["satir"]]

    # adımlar (alt başlıklı adım blokları da olabilir: "Sosu için;" ardından * satırları)
    adimlar = []
    notlar = []
    bosluk = False
    not_modu = False
    while j < n and not SON_RE.match(L[j]):
        s = temiz(L[j])
        if not s:
            if adimlar:
                bosluk = True
        elif s.startswith("#"):
            pass
        elif not not_modu and s.startswith("*"):
            adimlar.append(temiz(s.lstrip("*")))
            bosluk = False
        elif adimlar and (bosluk or not_modu or s.startswith(("✍", "Not", "Ek bilgi"))):
            # adımlardan sonra boş satırla ayrılmış yıldızsız paragraf = Hande'nin notu
            not_modu = True
            if not re.match(r"^(ek bilgi|not)\s*[:;]?$", s, re.I):
                notlar.append(s)
        elif adimlar and not alt_baslik_mi(s) and len(s) > 25:
            adimlar.append(s)  # yıldızsız devam satırı
        j += 1
    adimlar = [ig_cumlelerini_at(a) for a in adimlar]
    adimlar = [a for a in adimlar if a]

    # Afiyet olsun sonrası notlar
    if j < n:
        j += 1
        while j < n:
            s = temiz(L[j])
            if not re.match(r"^(ek bilgi|not)\s*[:;]?$", s, re.I):
                notlar.append(s)
            j += 1
    # notlar: anlatım satırı olmayanları ve 4 kelimeden kısa kalıntıları ("Servis tabağı", "Sevgiler.") at
    notlar = [ig_cumlelerini_at(re.sub(r"^[*✍️\s]+", "", x).strip()) for x in notlar]
    notlar = [x for x in ek_notlar if yazi_mi(x)] + [x for x in notlar if yazi_mi(x) and len(x.split()) > 4]
    hashtags = re.findall(r"#(\w+)", str(caption or ""))
    return {
        "baslik": baslik,
        "giris": giris,
        "gruplar": gruplar,
        "adimlar": adimlar,
        "notlar": notlar,
        "blok_sayisi": len(bloklar),
        "hashtags": hashtags,
        "afiyet": any(SON_RE.match(x) for x in L),
    }
