# HTTP Download → ZIP → Apify Storage

Actor שמוריד קובץ מקישור HTTP רגיל, דוחס אותו לקובץ ZIP ומעלה לאחסון Apify.

## קלט

| שדה | סוג | חובה | תיאור |
|-----|-----|-------|--------|
| `downloadUrl` | string | ✅ | קישור HTTP/HTTPS להורדה |
| `filename` | string | ❌ | שם הקובץ (ברירת מחדל: נגזר מה-URL) |
| `uploadToKeyValueStore` | boolean | ❌ | העלאת ZIP ל-KVS (ברירת מחדל: true) |
| `uploadToDataset` | boolean | ❌ | העלאת מטא-דאטה ל-Dataset (ברירת מחדל: true) |
| `timeout` | integer | ❌ | זמן timeout בשניות (ברירת מחדל: 3600) |

## פלט

- **Key-Value Store**: קובץ ה-ZIP תחת המפתח `<filename>.zip`
- **Dataset**: מטא-דאטה על ההורדה (גודל, שם, timestamp)

## דוגמה לקלט

```json
{
  "downloadUrl": "https://example.com/file.iso",
  "filename": "my_file.iso"
}
```
