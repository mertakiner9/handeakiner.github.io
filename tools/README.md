# tools/ — statik sayfa üreticileri

Botlar (Google, ChatGPT, Gemini, Perplexity) JavaScript çalıştırmadan okur. Bu betikler içeriği doğrudan HTML'e yazar.

| Betik | Ne zaman çalıştırılır | Ne yapar |
|---|---|---|
| `python3 tools/tarif_sayfalari_uret.py` | `recipes.csv` ya da `tools/tarif_listesi.json` değişince | `/tarif/<slug>/` sayfaları, `/tarif/` listesi, `tarif/sayfalar.js` (arşiv kartı → tarif sayfası), `sitemap.xml`, `llms.txt` tarif bölümü |
| `python3 tools/mevsim_statik.py` | Yeni Mevsim Sofrası haftası eklenince | Hafta sayfalarının ve `/mevsim-sofrasi/` listesinin içeriğini HTML'e yazar |

Yeni hafta eklerken sırası: hafta klasörünü ekle → `HAFTALAR` dizisine numarayı ekle → `mevsim_statik.py` → `tarif_sayfalari_uret.py` (sitemap'e haftayı ekler).

**Yeni tarif sayfası:** `tools/tarif_listesi.json` → `uretilen` listesine `sc` (Instagram kısa kodu), `slug`, `baslik` ekle. Sayfa caption'dan üretilir; caption'da olmayan bilgi (porsiyon, süre) eklenmez. `elle` listesindeki sayfalar elle hazırlanmıştır, betik onlara dokunmaz.

Gereken: Python 3.9+ ve pandas; Node.js (yalnızca veri JS nesnesi olarak yazılmış eski haftalar için).
