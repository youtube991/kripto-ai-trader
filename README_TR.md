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
