# Ahmed Pro Ultimate Signals v2.0 FINAL STABLE

مشروع مستقل عن بوت Bollinger، لكنه يستخدم نفس بنية الإرسال المستقرة التي نجحت في مشروع Bollinger.

## ما يرسله
- GOLDEN BULLISH / BEARISH — LIVE
- GOLDEN BULLISH / BEARISH — CONFIRMED
- BUY / SELL LIVE
- GOLDEN + HIGH MOMENTUM
- STRONG BUY / STRONG SELL
- إشارة قوية عند تحقق جميع الشروط

## ما لا يرسله
- لا يوجد Bollinger Upper Touch مستقل
- لا يوجد Bollinger Lower Touch مستقل
- لا يوجد FVG
- لا يوجد Order Block

## الفريمات
15m, 1h, 4h, 1d, 1w

## الأسواق
جميع عقود Binance USDⓈ-M Futures الدائمة والمنتهية بـ USDT.

## الثبات
- FIFO Telegram queue
- Retry عند Timeout
- احترام Telegram 429 و retry_after
- منع التكرار داخل نفس الشمعة
- عدم إرسال الحالات القديمة عند التشغيل
- إسقاط التنبيه إذا تأخر أكثر من 3 دقائق
- رسالة اختبار اتصال عند بدء التشغيل
- رسالة جاهزية بعد اكتمال تحميل الأسواق

## Railway Variables
TELEGRAM_BOT_TOKEN
TELEGRAM_CHAT_ID
PYTHONUNBUFFERED=1

اختياري:
TELEGRAM_STARTUP_TEST=true
TELEGRAM_READY_MESSAGE=true
MAX_ALERT_AGE_SECONDS=180
TELEGRAM_MIN_INTERVAL=1.15
