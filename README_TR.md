# Kripto AI Trader – Türkçe mobil panel

Binance Spot piyasa verilerini tarayan, teknik göstergelerle 0–100 fırsat skoru üreten, sanal portföyde pozisyon açıp kapatan ve işlemleri SQLite veritabanına kaydeden başlangıç sürümü.

## Mevcut özellikler
- Binance 24 saatlik USDT piyasalarını hacme göre tarama (ilk 35 uygun parite).
- 15 dakikalık mumlardan RSI, EMA 9/21/50, MACD ve hacim oranı.
- Teknik koşullara dayalı açıklanabilir fırsat puanı.
- 70+ skorla sanal alım; varsayılan stop %2,5 ve hedef %5.
- İşlem başına bakiye risk hedefi %1; pozisyon başına azami portföy büyüklüğü %25.
- En fazla 3 açık pozisyon; günlük gerçekleşen kayıp limiti.
- Stop/hedef izleme ve 5 dakikalık ani düşüş kontrolü.
- Mobil uyumlu Türkçe web paneli, işlem geçmişi ve K/Z özeti.
- Docker / Render dağıtım dosyaları.

## Önemli sınırlar
Bu sürümdeki "AI karar sistemi" gerçek bir öğrenen makine modeli değildir; göstergeleri birleştiren kural tabanlı puanlama motorudur. Performans veya kâr garantisi vermez. Backtest, komisyon/kayma modellemesi, Binance emir filtrelerinin kapsamlı doğrulanması ve bağımsız güvenlik denetimi yapılmadan gerçek parayla çalıştırılmamalıdır.

Sanal mod varsayılandır. Gerçek işlem düğmesi ancak sunucuda `ALLOW_LIVE_TRADING=true`, API anahtarları ve ccxt mevcutsa etkinleşir. API anahtarına **withdrawal/para çekme izni vermeyin**. Mümkünse IP kısıtlaması kullanın. Gerçek işlem kullanımı tamamen kullanıcının sorumluluğundadır.

## Yerel çalıştırma
```bash
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python app.py
```
Tarayıcıdan `http://localhost:5000` açın. Sunucunun internete erişimi olmalıdır.

## Render + GitHub
1. ZIP'i açın ve içindeki dosyaları GitHub deposunun kök dizinine yükleyin.
2. Render'da **New + → Blueprint** seçip GitHub deposunu bağlayın.
3. `render.yaml` ile servisi oluşturun.
4. Deploy bitince Render URL'sini telefondan açıp ana ekrana ekleyin.
5. Ücretsiz sunucu planlarında uyku/yeniden başlama olabilir; 7/24 kesintisiz çalışma garantisi yoktur. Kalıcı disk eklenmezse SQLite verisi deploy veya yeniden başlatmada kaybolabilir. Kalıcı kullanımda Render Persistent Disk veya yönetilen veritabanı gerekir.

## Test
```bash
python -m unittest discover -s tests -v
```

## Panel güvenliği
- Panel HTTP Basic parola koruması kullanır. `DASHBOARD_PASSWORD` tanımlanmadan panel açılmaz. Render Blueprint bu değeri otomatik üretir; Render Environment bölümünden kendi belirlediğiniz güçlü bir parola ile değiştirebilirsiniz.

## Güvenli ilk kurulum
- İlk testleri sanal modda yapın.
- `PAPER_START_BALANCE` sanal başlangıç bakiyesidir, gerçek para değildir.
- Gerçek emirler varsayılan olarak kapalıdır.
- Bu bot yalnızca Binance Spot içindir; vadeli işlemler/kaldıraç yoktur.


## Binance hesap bağlantısı — salt okunur güvenlik

- API anahtarlarını yalnızca Render servisinin Environment bölümünde sakla; GitHub'a veya kaynak koda yazma.
- Binance Global: yalnızca **Enable Reading** açık; **Spot & Margin Trading** ve **Withdrawals** kapalı; **Restrict access to trusted IPs only** açık olmalı. Uygulama Binance'in `/sapi/v1/account/apiRestrictions` yanıtıyla bu izinleri doğrular; işlem/çekim izni açık veya IP kısıtlaması kapalıysa bakiye sorgusunu reddeder.
- Binance TR: API Yönetimi ekranında yalnızca okuma için gereken izni bırak; alım-satım ve para çekme yetkilerini kapat; IP izin listesini etkinleştir. Binance TR'nin belgelenmiş hesap uç noktası API anahtarının çekim kapsamını ayrıca raporlamadığından bu kontrol operatör tarafından yapılır. Doğrulama tamamlanmadan Render'a `BINANCE_TR_READ_ONLY_CONFIRMED=true` ekleme; bu onay yoksa TR hesap sorgusu çalışmaz.
- Global değişkenler: `BINANCE_API_KEY`, `BINANCE_API_SECRET`. TR değişkenleri: `BINANCE_TR_API_KEY`, `BINANCE_TR_API_SECRET`, `BINANCE_TR_READ_ONLY_CONFIRMED`.
- Gerçek emir ve para çekme işlevleri uygulamada kapalıdır. Hesap bağlantı testi yalnızca bakiye okur.
- IP allowlist için Render servisinin çıkış IP adreslerini Render Dashboard'dan doğrula; sabit çıkış IP'si yoksa tahminî IP ekleme.


## Emir motoru — yalnızca simülasyon

- `simulated_order_engine.py` yalnızca bellek içinde çalışan test motorudur; CCXT veya Binance istemcisi kullanmaz ve borsaya emir isteği gönderemez.
- `POST /api/test-orders/simulate` form alanları: `client_order_id`, `symbol`, `side` (BUY/SELL), `quantity`, `price`, `filters` (JSON: minQty, maxQty, stepSize, tickSize, minNotional) ve isteğe bağlı `fill_ratio` (0–1).
- `GET /api/test-orders/<order_id>` simülasyon emrinin durumunu getirir.
- `POST /api/test-orders/<order_id>/cancel` yalnızca simülasyon emrini iptal eder.
- Tekrarlanan `client_order_id` aynı emri döndürür; aynı kimliğin farklı emir içeriğiyle kullanılması reddedilir. Kısmi gerçekleşme ve kalan miktar korunur.
- Emirler ve idempotency anahtarları mevcut settings key/value tablosunda simulated_order_ledger_v1 kaydı olarak saklanır; yeni tablo veya şema değişikliği yapılmaz. Servis yeniden başladığında emir defteri geri yüklenir. Durum değişiklikleri aynı süreçte kilitlenir; veritabanı yazımı başarısız olursa bellek değişikliği geri alınır. Mevcut Docker yapılandırması tek Gunicorn worker ve dört thread kullanır. Bu JSON defteri çoklu worker/çoklu servis instance ölçeklemesi için tasarlanmamıştır; böyle bir ölçekleme öncesinde veritabanı seviyesinde atomik kilitli kayıt katmanı gerekir.
- POST /api/test-orders/<order_id>/fills ayrı gerçekleşme kayıtlarını ekler; fill_id tekrarları idempotenttir, miktar stepSize ve fiyat tickSize katı olarak doğrulanır, ağırlıklı ortalama gerçekleşme fiyatı hesaplanır. Kalıcı defter yüklenirken emir, gerçekleşme toplamları ve idempotency eşleşmeleri doğrulanır.
- POST /api/test-orders/<order_id>/reconcile gönderilen gerçekleşme listesiyle yerel simülasyon defterini karşılaştırır; eksik, beklenmeyen veya değişmiş gerçekleşmeleri raporlar. Bu uç nokta borsaya bağlanmaz ve gerçek hesap mutabakatı değildir.
- Gerçek Binance hesap mutabakatı için güvenli salt-okunur API bağlantısı ve gerçek borsa gerçekleşme kayıtları gerekir. Binance bağlantısı ertelendiği için bu işlem kapalıdır.
- Gerçek emir gönderimi ve gerçek emir iptali kapalıdır.
- Test: `python -m unittest discover -s tests -v`.


## Simülasyon ve dayanıklılık test paketi

- Global USDT, TR USDT ve TR TRY sanal portföyleri ayrı bakiye anahtarları ve borsa/quote alanlarıyla izlenir. `/api/simulation/resilience` salt-okunur denetimi bu üç portföyün bakiye ve işlem ayrımını raporlar.
- Sanal işlem maliyetleri borsaya göre ayrı ayarlanabilir: `TRADING_FEE_RATE_GLOBAL`, `SIMULATED_SLIPPAGE_GLOBAL`, `TRADING_FEE_RATE_TR`, `SIMULATED_SLIPPAGE_TR`. Tanımlanmazsa mevcut `TRADING_FEE_RATE` ve `SIMULATED_SLIPPAGE` değerleri varsayılan olarak korunur. Bu değişkenler yalnızca sanal işlemleri etkiler.
- Dayanıklılık raporu Global fiyat, TR fiyat ve TR mum WebSocket akışlarının bağlantı durumunu, son mesaj yaşını, mesaj sayısını, kopma/yeniden bağlanma ve hata sayaçlarını gösterir.
- Rapor uç noktası: `GET /api/simulation/resilience`. Panelin mevcut parola koruması bu uç noktaya da uygulanır. Rapor salt-okunurdur; bakiye veya işlem kaydı değiştirmez ve borsaya emir göndermez.
- Maliyet hesaplama ve portföy ayrımı yardımcıları `simulation_resilience.py` içinde izole tutulur; testleri mevcut test komutuyla çalıştırılır.
- 24 saat, 72 saat ve 7 günlük kesintisiz çalışma testleri zaman tabanlı gözlemdir. Kod/CI testleri bu sürelerin geçtiğini kanıtlamaz; rapor uç noktası bu gözlem sırasında düzenli aralıklarla kaydedilmelidir. Render'ın yeniden başlatma/uyku davranışı uzun süreli testi kesintiye uğratabilir.
- Bağlantı kopması senaryoları mevcut WebSocket yeniden bağlanma mekanizmasını ve sayaçları izler; gerçek borsa hesabı, API anahtarı veya gerçek emir gerekmez.
