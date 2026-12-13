# Kontribusi

Jaga perubahan tetap kecil dan jelaskan perilaku yang diubah. Jangan masukkan
secret, config pribadi, database penonton, bunyi atau media pribadi, dan aset
yang lisensinya tidak jelas.

Sebelum pull request:

```bash
cargo test
cargo build --release
```

Sebutkan apa yang benar-benar diuji. Integrasi yang hanya diuji dengan mock
tidak boleh ditulis seolah sudah teruji dengan akun atau perangkat nyata.
