# Plugin Stream Deck UnicTocLite

Plugin lokal berdasarkan dokumentasi SDK Elgato. Belum
diuji di Stream Deck sungguhan: yang teruji baru manifest dan logika
`plugin.js` dengan WebSocket dan server tiruan.

Tombol: Putar Roda, Simulator Mulai, Simulator Berhenti, Reset Sesi,
Subathon +60 Detik, Countdown Mulai. Tiap tombol mengirim satu
`POST http://127.0.0.1:3000/api/control` dengan action `spin`,
`simulateStart`, `simulateStop`, `reset`, `subathonAdd` (amount 60), atau
`countdownStart`. Tidak ada secret di plugin dan tidak ada tujuan selain
komputer sendiri. UnicTocLite harus berjalan di port 3000; bila portnya beda,
ubah konstanta `UNICTOCLITE` di `plugin.js`. Tombol berkedip alert bila UnicTocLite
mati atau perintah ditolak.

## Pasang manual

Cara umum plugin Stream Deck yang belum terverifikasi di sini: salin folder
`com.unictoclite.control.sdPlugin` ke folder plugin Stream Deck, lalu jalankan
ulang aplikasi Stream Deck.

- Windows: `%APPDATA%\Elgato\StreamDeck\Plugins\`
- macOS: `~/Library/Application Support/com.elgato.StreamDeck/Plugins/`

Sesudah itu kategori UnicTocLite seharusnya muncul di daftar aksi. Belum ada
berkas `.streamDeckPlugin` hasil packaging resmi dan belum ada editor
settings tombol, jadi angka subathon tetap 60 detik kecuali settings tombol
diisi dari tempat lain.
