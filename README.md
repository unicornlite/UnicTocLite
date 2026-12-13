<h1>Unic<sup>Toc</sup></h1>

Toolkit TikTok LIVE lokal dalam satu binary Rust. UnicToc menyediakan
dashboard Start, Setup, Overlays, Actions, Sounds, Chat, Points, Tools, dan
Song, lengkap dengan overlay browser source, actions dan events, goal, games,
poin penonton, TTS, simulator, serta integrasi lokal.

Tidak terafiliasi dengan TikTok, ByteDance, Euler Stream, Spotify, OBS,
Streamer.bot, Voicemod, Minecraft, atau Elgato.

![Overlays](docs/screenshots/overlays.png)

## Fitur

- Dashboard dan simulator penuh tanpa key: chat, gift, like, follow, share,
  join, penonton, subscribe, system.
- Actions and Events: action reusable, starter pack, rules dengan filter
  pelaku, gift/keyword/ambang, aktivitas pertama, prioritas gift spesifik,
  cooldown global dan per pengguna, screen, durasi, fade, volume, aksi acak.
  Aksi alert, media, bunyi, TTS, goal, poin, webhook, OBS scene/source,
  keystroke/mouse Windows, roda, timer, Streamer.bot, Voicemod, Minecraft,
  balasan lokal, countdown.
- Overlay transparan: alerts, chat, goals, frame, banner, gift-chart,
  counters, lastx, countdown, wheel, games, subathon, challenge, likeathon,
  leaderboard, gift-feed, top-gifters, top-liker, last-liker, streak,
  coin-jar, coin-match, gift-battle, fullscreen-alerts, snow, progress,
  song-queue, poll, gift-counter, countdown-goals, gift-cannon,
  like-fountain, emojify, gift-firework. Dock OBS: `/dock`, `/dock/chat`,
  `/dock/activity`.
- Goal likes, shares, follows, viewers, coins, gifts, points, subs, tiga
  custom, poll, countdown goals, manual, perilaku saat tercapai, action.
- Wheel of Fortune berpoin, banyak Wheel of Actions bersegmen warna, subathon
  per sumber termasuk nilai negatif, preset timer, grup gift, challenge
  bertahap, Likeathon peringkat meluruh, coin jar/match/battle, countdown,
  Points Drop dan Halving manual.
- Database penonton persisten, poin dan level, ledger, leaderboard, adjust
  manual, mata uang sendiri, poin per menit, bonus subscriber, harga spin
  dan lagu, sesi dan riwayat.
- TTS browser: suara, rate, pitch, volume, template chat/gift/follow/join/sub,
  kelompok penonton, filter kata dan pengguna, spam, cooldown, batas antrean
  dan panjang, charge points, log terfilter, suara per penonton.
- Bunyi bawaan, upload bunyi dan media lokal, soundboard, hotkey saat
  dashboard fokus.
- Commands custom dengan cooldown, biaya, variabel, plus !points, !level,
  !song, !sr, !songrequest, !play, !uptime, !viewers, !wheel, !spin, !vote.
  Balasan masuk antrean lokal, tidak diposting ke TikTok.
- Event API SSE `/api/events`, webhook keluar, kontrol lokal `/api/control`,
  profil lokal, preset selektif tujuh area, ekspor/impor aman, undo.
- Integrasi: Euler Stream, OBS WebSocket v5, Spotify PKCE, Streamer.bot,
  Voicemod Control API, Minecraft RCON, plugin Stream Deck lokal di
  `integrations/streamdeck/`.
- PWA dari server lokal: manifest, service worker, ikon sendiri.

## Status pengujian

Teruji lokal: `cargo test`, build release Linux, endpoint HTTP, mock
OBS/Streamer.bot/Voicemod/Minecraft/webhook, dan smoke browser dashboard.

Belum teruji dengan akun atau perangkat nyata: TikTok LIVE lewat Euler Stream,
OBS, Spotify, Streamer.bot, Voicemod, Minecraft, Stream Deck, dan Windows.
Format pesan Euler dapat berbeda antar dokumentasi, jadi parser dibuat
defensif dan mungkin perlu penyesuaian sesudah sampel live pertama. Kode
keystroke dan mouse Win32 lolos typecheck terpisah, tetapi binary Windows utuh
belum dibangun dan diuji di Windows. PWA juga belum diuji dipasang di HP.

UnicToc tidak memposting chat ke TikTok dan tidak memakai cookie sesi atau
otomasi login. Balasan command hanya masuk antrean lokal. PWA bukan aplikasi
mobile native yang berjalan di latar.

## Jalanin

Windows, sesudah pasang Rust dari https://rustup.rs:

```powershell
cd UnicToc
cargo run --release
```

Linux:

```bash
source ~/.cargo/env
cd UnicToc
cargo run --release
# simulator langsung: SIMULATE=1 cargo run --release
```

Buka http://127.0.0.1:3000. Default hanya loopback. Jangan buka server tanpa
login ini ke internet. Overlay ditempel sebagai Browser Source OBS, LIVE
Studio, atau Streamlabs. Bunyi dan TTS keluar dari tab dashboard sesudah klik
pertama.

## Env

| Variabel | Keterangan |
| --- | --- |
| `EULER_API_KEY` | Key Euler Stream untuk live |
| `HOST`, `PORT` | Default 127.0.0.1 dan 3000 |
| `SIMULATE=1` | Simulator langsung jalan |
| `UNICTOC_CONFIG`, `UNICTOC_DATA`, `UNICTOC_SOUNDS`, `UNICTOC_MEDIA` | Path lokal |
| `UNICTOC_CONTROL_ORIGINS` | Origin plugin lokal tambahan, dipisah koma |
| `OBS_WEBSOCKET_URL`, `OBS_WEBSOCKET_PASSWORD` | Default ws://127.0.0.1:4455 |
| `SPOTIFY_CLIENT_ID`, `SPOTIFY_TOKEN_FILE` | OAuth PKCE; redirect harus sama persis dengan callback lokal yang ditampilkan alur login |
| `STREAMERBOT_WS_URL`, `STREAMERBOT_PASSWORD` | Default ws://127.0.0.1:8080/ |
| `VOICEMOD_CLIENT_KEY`, `VOICEMOD_WS_URL` | URL kosong berarti coba port resmi |
| `MINECRAFT_RCON_ADDR`, `MINECRAFT_RCON_PASSWORD` | Host:port RCON. RCON tidak terenkripsi, pakai jaringan tepercaya |

Secret tidak masuk config, status, log, ekspor default, atau zip. Token
Spotify default `.unictoc-spotify.json` dan terabaikan git.

## Keamanan

Server default loopback, CORS hanya `/api/control` untuk origin loopback atau
yang disebut eksplisit, upload dibatasi ukuran/nama/ekstensi dan traversal
ditolak, webhook menolak metadata/link-local/redirect, tidak ada shell action
bebas. Perintah Minecraft hanya dari config/kontrol lokal dan placeholder
penonton disanitasi jadi satu token. Batas webhook tersisa: DNS di-resolve
ulang oleh klien HTTP, jadi DNS rebinding yang berubah di antara cek dan
koneksi masih mungkin.

Tes: `cargo test`.
