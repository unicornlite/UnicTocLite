# Aturan proyek UnicTocLite

- Aplikasi utama memakai Rust. Dashboard dan overlay memakai HTML, CSS, dan
  JavaScript yang tertanam di binary; plugin Stream Deck memakai JavaScript.
- Sesudah perubahan, jalankan `cargo test` dan `cargo build --release`.
  Perubahan UI juga diuji dengan menjalankan server lokal dan membukanya di
  browser. Jangan klaim integrasi teruji nyata bila baru diuji dengan mock.
- Sesudah perubahan kode yang besar, jalankan Graphify lokal untuk memetakan
  hubungan kode, dengan `GRAPHIFY_BACKEND=none` dan
  `GRAPHIFY_QUERY_LOG_DISABLE=1`. Jangan pakai backend LLM atau cloud
  Graphify untuk proyek ini.
- `graphify-out/` hanya hasil lokal dan tidak boleh di-commit.
- Jangan commit secret, API key, password, token, config pribadi, database
  penonton, URL webhook rahasia, bunyi atau media pengguna, dan data pribadi
  lain.
- Pesan commit tanpa tanda tangan AI.
- Server default hanya loopback dan tanpa login. Jangan ubah default itu
  menjadi terbuka ke internet.
