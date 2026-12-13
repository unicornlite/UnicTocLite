//! Integrasi lokal UnicTocLite: OBS WebSocket v5, Streamer.bot, Voicemod,
//! Spotify PKCE, webhook, dan keystroke Windows.
//!
//! Format protokol mengikuti dokumentasi resmi tiap layanan. Secret hanya dari env atau file token lokal, tidak pernah
//! dilog dan tidak pernah masuk status. Koneksi WebSocket dibuat per operasi
//! lalu ditutup: aplikasi lokal boleh mati/hidup kapan saja tanpa state basi,
//! dan satu operasi yang macet tidak mengunci operasi lain.

use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::env;
use std::fs;
use std::io::{Read, Write};
use std::net::{IpAddr, TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, Once};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tungstenite::stream::MaybeTlsStream;
use tungstenite::{Message, WebSocket};

const WS_TIMEOUT: Duration = Duration::from_secs(5);
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);
const WEBHOOK_TIMEOUT: Duration = Duration::from_secs(8);
/// Port resmi Voicemod Control API, urut seperti dokumennya.
const VOICEMOD_PORTS: [u16; 11] = [
    59129, 20000, 39273, 42152, 43782, 46667, 35679, 37170, 38501, 33952, 30546,
];
const SPOTIFY_SCOPES: &str =
    "user-read-currently-playing user-read-playback-state user-modify-playback-state";

type Ws = WebSocket<MaybeTlsStream<TcpStream>>;

pub struct Integrations {
    obs_url: String,
    obs_password: Option<String>,
    streamerbot_url: String,
    streamerbot_password: Option<String>,
    voicemod_url: Option<String>,
    voicemod_key: Option<String>,
    minecraft_addr: Option<String>,
    minecraft_password: Option<String>,
    spotify_client_id: Option<String>,
    spotify_token_file: PathBuf,
    pkce: Mutex<Option<Pkce>>,
    spotify: Mutex<Option<SpotifyToken>>,
}

struct Pkce {
    state: String,
    verifier: String,
    created_at: u64,
}

#[derive(Clone, Serialize, Deserialize)]
struct SpotifyToken {
    access_token: String,
    #[serde(default)]
    refresh_token: Option<String>,
    expires_at: u64,
    #[serde(default)]
    scope: String,
}

impl Default for Integrations {
    fn default() -> Self {
        Self::new()
    }
}

impl Integrations {
    pub fn new() -> Self {
        ensure_crypto();
        let token_file = PathBuf::from(
            env_var("SPOTIFY_TOKEN_FILE").unwrap_or_else(|| ".unictoclite-spotify.json".into()),
        );
        let spotify = load_spotify(&token_file);
        Self {
            obs_url: env_var("OBS_WEBSOCKET_URL")
                .map(|v| v.trim().to_string())
                .unwrap_or_else(|| "ws://127.0.0.1:4455".into()),
            obs_password: env_var("OBS_WEBSOCKET_PASSWORD"),
            streamerbot_url: env_var("STREAMERBOT_WS_URL")
                .map(|v| v.trim().to_string())
                .unwrap_or_else(|| "ws://127.0.0.1:8080/".into()),
            streamerbot_password: env_var("STREAMERBOT_PASSWORD"),
            voicemod_url: env_var("VOICEMOD_WS_URL").map(|v| v.trim().to_string()),
            voicemod_key: env_var("VOICEMOD_CLIENT_KEY"),
            minecraft_addr: env_var("MINECRAFT_RCON_ADDR").map(|v| v.trim().to_string()),
            minecraft_password: env_var("MINECRAFT_RCON_PASSWORD"),
            spotify_client_id: env_var("SPOTIFY_CLIENT_ID").map(|v| v.trim().to_string()),
            spotify_token_file: token_file,
            pkce: Mutex::new(None),
            spotify: Mutex::new(spotify),
        }
    }

    pub fn status(&self) -> Value {
        json!({
            "obs": {
                "url": redact_url(&self.obs_url),
                "passwordSet": self.obs_password.is_some(),
                "configured": true,
            },
            "streamerbot": {
                "url": redact_url(&self.streamerbot_url),
                "passwordSet": self.streamerbot_password.is_some(),
                "configured": true,
            },
            "voicemod": {
                "url": self.voicemod_url.as_deref().map(redact_url),
                "clientKeySet": self.voicemod_key.is_some(),
                "configured": self.voicemod_key.is_some(),
            },
            "spotify": self.spotify_status(),
            "webhook": { "configured": true },
            "minecraft": {
                "configured": self.minecraft_addr.is_some() && self.minecraft_password.is_some(),
                "addr": self.minecraft_addr,
                "passwordSet": self.minecraft_password.is_some(),
                "protocol": "Source RCON (TCP, tanpa enkripsi)",
            },
            "keystroke": { "available": cfg!(windows), "os": env::consts::OS },
            "streamDeck": { "plugin": "integrations/streamdeck", "tested": false },
        })
    }

    // ---------------------------------------------------------------- OBS

    pub fn obs_scenes(&self) -> Result<Value, String> {
        let mut ws = self.obs_connect()?;
        let data = obs_request(&mut ws, "GetSceneList", None);
        let _ = ws.close(None);
        data
    }

    pub fn obs_scene(&self, name: &str) -> Result<Value, String> {
        let name = clean_name(name, "nama scene OBS")?;
        let mut ws = self.obs_connect()?;
        let out = obs_request(
            &mut ws,
            "SetCurrentProgramScene",
            Some(json!({ "sceneName": name })),
        );
        let _ = ws.close(None);
        out?;
        Ok(json!({ "ok": true, "scene": name }))
    }

    pub fn obs_source(&self, scene: &str, source: &str, visible: bool) -> Result<Value, String> {
        let scene = clean_name(scene, "nama scene OBS")?;
        let source = clean_name(source, "nama source OBS")?;
        let mut ws = self.obs_connect()?;
        let out = (|| {
            let found = obs_request(
                &mut ws,
                "GetSceneItemId",
                Some(json!({ "sceneName": scene, "sourceName": source })),
            )?;
            let id = found
                .get("sceneItemId")
                .and_then(Value::as_i64)
                .ok_or("OBS tidak mengembalikan sceneItemId")?;
            obs_request(
                &mut ws,
                "SetSceneItemEnabled",
                Some(json!({
                    "sceneName": scene,
                    "sceneItemId": id,
                    "sceneItemEnabled": visible,
                })),
            )?;
            Ok(json!({
                "ok": true, "scene": scene, "source": source,
                "sceneItemId": id, "visible": visible,
            }))
        })();
        let _ = ws.close(None);
        out
    }

    fn obs_connect(&self) -> Result<Ws, String> {
        let mut ws = ws_connect(&self.obs_url, "OBS", WS_TIMEOUT)?;
        let hello = ws_wait(&mut ws, "OBS", WS_TIMEOUT, |_| true)?;
        if hello.get("op").and_then(Value::as_u64) != Some(0) {
            return Err("OBS: pesan pertama bukan Hello (op 0), ini bukan OBS WebSocket v5".into());
        }
        let d = hello.get("d").cloned().unwrap_or(Value::Null);
        let server_rpc = d.get("rpcVersion").and_then(Value::as_u64).unwrap_or(1);
        if server_rpc == 0 {
            return Err("OBS: rpcVersion server 0 tidak didukung".into());
        }
        let mut identify = json!({ "rpcVersion": server_rpc.min(1) });
        if let Some(auth) = d.get("authentication") {
            let password = self.obs_password.as_deref().ok_or(
                "OBS meminta password: isi OBS_WEBSOCKET_PASSWORD lalu jalankan ulang UnicTocLite",
            )?;
            let salt = auth.get("salt").and_then(Value::as_str).unwrap_or("");
            let challenge = auth.get("challenge").and_then(Value::as_str).unwrap_or("");
            identify["authentication"] = json!(ws_auth(password, salt, challenge));
        }
        ws_send(&mut ws, "OBS", &json!({ "op": 1, "d": identify }))?;
        // Password salah membuat OBS menutup koneksi di sini, bukan membalas error.
        ws_wait(&mut ws, "OBS", WS_TIMEOUT, |v| {
            v.get("op").and_then(Value::as_u64) == Some(2)
        })
        .map_err(|e| format!("{e} (periksa password OBS WebSocket)"))?;
        Ok(ws)
    }

    // --------------------------------------------------------- Streamer.bot

    pub fn streamerbot_action(&self, name: &str, args: &Value) -> Result<Value, String> {
        let name = clean_name(name, "nama action Streamer.bot")?;
        let args = match args {
            Value::Null => json!({}),
            Value::Object(_) => args.clone(),
            _ => return Err("args Streamer.bot harus object JSON".into()),
        };
        let mut ws = ws_connect(&self.streamerbot_url, "Streamer.bot", WS_TIMEOUT)?;
        let out = (|| {
            let hello = ws_wait(&mut ws, "Streamer.bot", WS_TIMEOUT, |_| true)?;
            // Auth hanya bila server memintanya dan password ada: bawaan
            // Streamer.bot tidak menegakkan auth kecuali mode Enforce.
            if let (Some(auth), Some(password)) =
                (hello.get("authentication"), self.streamerbot_password.as_deref())
            {
                let salt = auth.get("salt").and_then(Value::as_str).unwrap_or("");
                let challenge = auth.get("challenge").and_then(Value::as_str).unwrap_or("");
                let id = next_id();
                ws_send(
                    &mut ws,
                    "Streamer.bot",
                    &json!({
                        "request": "Authenticate", "id": id,
                        "authentication": ws_auth(password, salt, challenge),
                    }),
                )?;
                let res = wait_id(&mut ws, "Streamer.bot", &id, WS_TIMEOUT)?;
                check_error_field(&res, "Streamer.bot Authenticate")?;
            }
            let id = next_id();
            ws_send(
                &mut ws,
                "Streamer.bot",
                &json!({
                    "request": "DoAction", "id": id,
                    "action": { "name": name }, "args": args,
                }),
            )?;
            let res = wait_id(&mut ws, "Streamer.bot", &id, WS_TIMEOUT)?;
            check_error_field(&res, "Streamer.bot DoAction")?;
            Ok(json!({ "ok": true, "action": name, "response": res }))
        })();
        let _ = ws.close(None);
        out
    }

    // ------------------------------------------------------------- Voicemod

    pub fn voicemod_action(&self, action: &str, value: &str) -> Result<Value, String> {
        // Validasi dulu sebelum jaringan, supaya aksi salah gagal jelas.
        let messages = voicemod_messages(action, value)?;
        let key = self.voicemod_key.as_deref().ok_or(
            "VOICEMOD_CLIENT_KEY belum diisi: minta client key di situs Voicemod Control API",
        )?;
        let mut ws = self.voicemod_connect()?;
        let out = (|| {
            let id = next_id();
            ws_send(
                &mut ws,
                "Voicemod",
                &json!({
                    "id": id, "action": "registerClient",
                    "payload": { "clientKey": key },
                }),
            )?;
            // Skema balasan registerClient tidak terdokumentasi lengkap:
            // tunggu sebentar, diam bukan kegagalan, koneksi ditutup iya.
            if let Some(res) =
                ws_wait_opt(&mut ws, "Voicemod", Duration::from_millis(800), |v| {
                    v.get("id").and_then(Value::as_str) == Some(id.as_str())
                })?
            {
                check_error_field(&res, "Voicemod registerClient")?;
            }
            let mut response = Value::Null;
            for (i, (name, payload)) in messages.iter().enumerate() {
                if i > 0 {
                    // beep sekali: nyala lalu mati, beri jarak supaya terdengar.
                    std::thread::sleep(Duration::from_millis(400));
                }
                let id = next_id();
                ws_send(
                    &mut ws,
                    "Voicemod",
                    &json!({ "id": id, "action": name, "payload": payload }),
                )?;
                // playMeme memang tanpa balasan menurut dokumen resmi.
                if let Some(res) =
                    ws_wait_opt(&mut ws, "Voicemod", Duration::from_millis(800), |v| {
                        v.get("id").and_then(Value::as_str) == Some(id.as_str())
                    })?
                {
                    check_error_field(&res, "Voicemod")?;
                    response = res;
                }
            }
            Ok(json!({
                "ok": true, "action": action,
                "acknowledged": !response.is_null(), "response": response,
            }))
        })();
        let _ = ws.close(None);
        out
    }

    fn voicemod_connect(&self) -> Result<Ws, String> {
        if let Some(url) = &self.voicemod_url {
            return ws_connect(url, "Voicemod", WS_TIMEOUT);
        }
        for port in VOICEMOD_PORTS {
            let url = format!("ws://localhost:{port}/v1");
            if let Ok(ws) = ws_connect(&url, "Voicemod", Duration::from_secs(1)) {
                return Ok(ws);
            }
        }
        Err(format!(
            "Voicemod tidak ketemu di {} port resmi Control API: pastikan aplikasi Voicemod berjalan, atau isi VOICEMOD_WS_URL",
            VOICEMOD_PORTS.len()
        ))
    }

    // -------------------------------------------------------------- Spotify

    pub fn spotify_status(&self) -> Value {
        let token = lock(&self.spotify);
        json!({
            "configured": self.spotify_client_id.is_some(),
            "clientIdSet": self.spotify_client_id.is_some(),
            "connected": token.is_some(),
            "expiresAt": token.as_ref().map(|t| t.expires_at),
            "scope": token.as_ref().map(|t| t.scope.clone()),
        })
    }

    pub fn spotify_login_url(&self, redirect: &str) -> Result<String, String> {
        let client_id = self
            .spotify_client_id
            .as_deref()
            .ok_or("SPOTIFY_CLIENT_ID belum diisi")?;
        parse_url(redirect, &[("http", 80), ("https", 443)], "redirect Spotify")?;
        let verifier = random_urlsafe(64)?;
        let state = random_urlsafe(24)?;
        let challenge = pkce_challenge(&verifier);
        *lock(&self.pkce) = Some(Pkce {
            state: state.clone(),
            verifier,
            created_at: now_secs(),
        });
        Ok(format!(
            "https://accounts.spotify.com/authorize?client_id={}&response_type=code&redirect_uri={}&state={}&scope={}&code_challenge_method=S256&code_challenge={}",
            url_encode(client_id),
            url_encode(redirect),
            url_encode(&state),
            url_encode(SPOTIFY_SCOPES),
            url_encode(&challenge),
        ))
    }

    pub fn spotify_callback(
        &self,
        code: &str,
        state: &str,
        redirect: &str,
    ) -> Result<Value, String> {
        let client_id = self
            .spotify_client_id
            .clone()
            .ok_or("SPOTIFY_CLIENT_ID belum diisi")?;
        if code.trim().is_empty() {
            return Err("callback Spotify tanpa code".into());
        }
        // Sekali pakai: percobaan apa pun menghabiskan verifier yang menunggu.
        let pkce = lock(&self.pkce)
            .take()
            .ok_or("tidak ada login Spotify yang menunggu, mulai login lagi")?;
        if now_secs().saturating_sub(pkce.created_at) > 600 {
            return Err("login Spotify kedaluwarsa (10 menit), mulai login lagi".into());
        }
        if !ct_eq(&pkce.state, state) {
            return Err("state Spotify tidak cocok, callback ditolak".into());
        }
        let agent = http_agent(HTTP_TIMEOUT, 0, true);
        let res = agent
            .post("https://accounts.spotify.com/api/token")
            .send_form([
                ("grant_type", "authorization_code"),
                ("code", code),
                ("redirect_uri", redirect),
                ("client_id", client_id.as_str()),
                ("code_verifier", pkce.verifier.as_str()),
            ])
            .map_err(|e| http_err("Spotify", e))?;
        let (status, body) = read_response(res, 256 * 1024);
        if status != 200 {
            return Err(spotify_error(status, &body));
        }
        let value: Value =
            serde_json::from_str(&body).map_err(|_| "balasan token Spotify bukan JSON")?;
        let token = token_from_response(&value, None)?;
        self.save_spotify(&token)?;
        *lock(&self.spotify) = Some(token);
        let mut out = self.spotify_status();
        out["ok"] = json!(true);
        Ok(out)
    }

    pub fn spotify_search(&self, q: &str) -> Result<Value, String> {
        let q = q.trim();
        if q.is_empty() || q.chars().count() > 200 {
            return Err("kata cari Spotify kosong atau kepanjangan".into());
        }
        let url = format!(
            "https://api.spotify.com/v1/search?q={}&type=track",
            url_encode(q)
        );
        let (status, body) = self.spotify_api("GET", &url)?;
        if !(200..300).contains(&status) {
            return Err(spotify_error(status, &body));
        }
        serde_json::from_str(&body).map_err(|_| "balasan cari Spotify bukan JSON".to_string())
    }

    pub fn spotify_queue(&self, uri: &str) -> Result<Value, String> {
        if !valid_spotify_uri(uri) {
            return Err("uri Spotify harus spotify:track:<id> atau spotify:episode:<id>".into());
        }
        let url = format!(
            "https://api.spotify.com/v1/me/player/queue?uri={}",
            url_encode(uri)
        );
        let (status, body) = self.spotify_api("POST", &url)?;
        if !(200..300).contains(&status) {
            return Err(spotify_error(status, &body));
        }
        Ok(json!({ "ok": true, "status": status, "uri": uri }))
    }

    pub fn spotify_skip(&self) -> Result<Value, String> {
        let (status, body) =
            self.spotify_api("POST", "https://api.spotify.com/v1/me/player/next")?;
        if !(200..300).contains(&status) {
            return Err(spotify_error(status, &body));
        }
        Ok(json!({ "ok": true, "status": status }))
    }

    pub fn spotify_now(&self) -> Result<Value, String> {
        let (status, body) = self.spotify_api(
            "GET",
            "https://api.spotify.com/v1/me/player/currently-playing",
        )?;
        if status == 204 || (status == 200 && body.trim().is_empty()) {
            return Ok(json!({ "ok": true, "is_playing": false, "item": null }));
        }
        if !(200..300).contains(&status) {
            return Err(spotify_error(status, &body));
        }
        serde_json::from_str(&body).map_err(|_| "balasan Spotify bukan JSON".to_string())
    }

    fn spotify_api(&self, method: &str, url: &str) -> Result<(u16, String), String> {
        // Satu kali refresh paksa bila token ditolak di tengah jalan.
        let mut attempt = 0;
        loop {
            let token = self.spotify_access_token(attempt == 1)?;
            let agent = http_agent(HTTP_TIMEOUT, 0, true);
            let auth = format!("Bearer {token}");
            let res = if method == "GET" {
                agent.get(url).header("Authorization", &auth).call()
            } else {
                agent.post(url).header("Authorization", &auth).send_empty()
            }
            .map_err(|e| http_err("Spotify", e))?;
            let (status, body) = read_response(res, 2 * 1024 * 1024);
            if status != 401 || attempt == 1 {
                return Ok((status, body));
            }
            attempt += 1;
        }
    }

    fn spotify_access_token(&self, force: bool) -> Result<String, String> {
        let mut guard = lock(&self.spotify);
        let token = guard
            .clone()
            .ok_or("Spotify belum terhubung: login dulu dari dashboard")?;
        if !force && token.expires_at > now_secs() + 60 {
            return Ok(token.access_token);
        }
        let Some(refresh) = token.refresh_token.clone() else {
            if token.expires_at > now_secs() {
                return Ok(token.access_token);
            }
            return Err("token Spotify habis dan tidak ada refresh token, login lagi".into());
        };
        let client_id = self
            .spotify_client_id
            .clone()
            .ok_or("SPOTIFY_CLIENT_ID belum diisi")?;
        let agent = http_agent(HTTP_TIMEOUT, 0, true);
        let res = agent
            .post("https://accounts.spotify.com/api/token")
            .send_form([
                ("grant_type", "refresh_token"),
                ("refresh_token", refresh.as_str()),
                ("client_id", client_id.as_str()),
            ])
            .map_err(|e| http_err("Spotify", e))?;
        let (status, body) = read_response(res, 256 * 1024);
        if status != 200 {
            if body.contains("invalid_grant") {
                *guard = None;
                let _ = fs::remove_file(&self.spotify_token_file);
                return Err(
                    "refresh token Spotify tidak berlaku lagi, login ulang dari dashboard".into(),
                );
            }
            return Err(spotify_error(status, &body));
        }
        let value: Value =
            serde_json::from_str(&body).map_err(|_| "balasan token Spotify bukan JSON")?;
        // Balasan refresh boleh tanpa refresh_token baru: yang lama dipertahankan.
        let fresh = token_from_response(&value, token.refresh_token.clone())?;
        self.save_spotify(&fresh)?;
        let access = fresh.access_token.clone();
        *guard = Some(fresh);
        Ok(access)
    }

    fn save_spotify(&self, token: &SpotifyToken) -> Result<(), String> {
        if let Some(parent) = self.spotify_token_file.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)
                    .map_err(|e| format!("folder token Spotify tidak bisa dibuat: {e}"))?;
            }
        }
        let tmp = PathBuf::from(format!("{}.tmp", self.spotify_token_file.display()));
        let text = serde_json::to_string(token).map_err(|e| e.to_string())?;
        let _ = fs::remove_file(&tmp);
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        use std::io::Write;
        options
            .open(&tmp)
            .and_then(|mut f| f.write_all(text.as_bytes()))
            .map_err(|e| format!("token Spotify tidak bisa ditulis: {e}"))?;
        fs::rename(&tmp, &self.spotify_token_file)
            .map_err(|e| format!("token Spotify tidak bisa disimpan: {e}"))
    }
}

// ---------------------------------------------------------------- Minecraft RCON
// Protokol publik Minecraft Wiki (https://minecraft.wiki/w/Rcon), yaitu
// Source RCON: paket TCP int32 little-endian length, request id, type,
// payload ASCII berujung NUL, lalu satu byte pad NUL. Type 3 login,
// 2 perintah dan respons login, 0 respons perintah. Id -1 berarti login
// gagal. Respons bisa terpecah banyak paket, jadi sesudah perintah dikirim
// satu paket penanda type 200 seperti yang disarankan wiki itu; respons
// penanda membuktikan semua potongan perintah sudah diterima. RCON tidak
// terenkripsi: alamat dan kata sandi hanya dari env pemilik mesin.

const RCON_TIMEOUT: Duration = Duration::from_secs(5);

impl Integrations {
    pub fn minecraft_command(&self, command: &str) -> Result<Value, String> {
        let command = validate_rcon_command(command)?;
        let addr = self.minecraft_addr.as_deref().ok_or(
            "Minecraft RCON belum diatur: set env MINECRAFT_RCON_ADDR (host:port) dan MINECRAFT_RCON_PASSWORD",
        )?;
        let password = self.minecraft_password.as_deref().ok_or(
            "Minecraft RCON belum diatur: set env MINECRAFT_RCON_PASSWORD",
        )?;
        if password.is_empty() || password.len() > 256 || !password.is_ascii()
            || password.chars().any(char::is_control) {
            return Err("MINECRAFT_RCON_PASSWORD tidak valid untuk RCON (ASCII, tanpa kontrol)".into());
        }
        // Tanpa port memakai port bawaan RCON Minecraft 25575.
        let socket = addr.to_socket_addrs().ok().and_then(|mut a| a.next())
            .or_else(|| format!("{addr}:25575").to_socket_addrs().ok().and_then(|mut a| a.next()))
            .ok_or("MINECRAFT_RCON_ADDR tidak valid, pakai host:port")?;
        let mut stream = TcpStream::connect_timeout(&socket, RCON_TIMEOUT)
            .map_err(|e| format!("gagal konek Minecraft RCON di {addr}: {e}"))?;
        stream.set_read_timeout(Some(RCON_TIMEOUT)).ok();
        stream.set_write_timeout(Some(RCON_TIMEOUT)).ok();

        rcon_write(&mut stream, 1, 3, password)?;
        loop {
            let (id, kind, _) = rcon_read(&mut stream)?;
            if id == -1 {
                return Err("login Minecraft RCON ditolak, periksa MINECRAFT_RCON_PASSWORD".into());
            }
            // Sebagian server Source mengirim respons kosong type 0 dulu.
            if kind == 0 { continue; }
            if id != 1 || kind != 2 {
                return Err("respons login Minecraft RCON tidak dikenal".into());
            }
            break;
        }
        rcon_write(&mut stream, 2, 2, &command)?;
        rcon_write(&mut stream, 3, 200, "")?;
        let mut output = String::new();
        for _ in 0..32 {
            let (id, kind, body) = rcon_read(&mut stream)?;
            if id == 3 { break; }
            if id == -1 {
                return Err("Minecraft RCON menolak perintah karena sesi belum login".into());
            }
            if id != 2 || kind != 0 {
                return Err("respons Minecraft RCON tidak dikenal".into());
            }
            output.push_str(&body);
            if output.len() > 65_536 {
                return Err("respons Minecraft RCON kepanjangan".into());
            }
        }
        Ok(json!({ "ok": true, "command": command, "output": output }))
    }
}

/// Satu perintah RCON saja: ASCII cetak, tanpa newline atau kontrol lain,
/// jadi tidak ada perintah kedua yang bisa diselundupkan lewat teks.
pub fn validate_rcon_command(command: &str) -> Result<String, String> {
    let command = command.trim();
    if command.is_empty() {
        return Err("perintah Minecraft kosong".into());
    }
    if command.len() > 1000 {
        return Err("perintah Minecraft kepanjangan (maksimum 1000 byte)".into());
    }
    if !command.is_ascii() || command.chars().any(|c| c.is_control()) {
        return Err("perintah Minecraft harus ASCII satu baris tanpa karakter kontrol".into());
    }
    Ok(command.to_string())
}

fn rcon_write(stream: &mut TcpStream, id: i32, kind: i32, body: &str) -> Result<(), String> {
    let mut packet = Vec::with_capacity(body.len() + 14);
    packet.extend_from_slice(&((body.len() + 10) as i32).to_le_bytes());
    packet.extend_from_slice(&id.to_le_bytes());
    packet.extend_from_slice(&kind.to_le_bytes());
    packet.extend_from_slice(body.as_bytes());
    packet.extend_from_slice(&[0, 0]);
    stream.write_all(&packet).map_err(|e| format!("gagal kirim Minecraft RCON: {e}"))
}

fn rcon_read(stream: &mut TcpStream) -> Result<(i32, i32, String), String> {
    let mut head = [0u8; 4];
    stream.read_exact(&mut head).map_err(|e| format!("gagal baca Minecraft RCON: {e}"))?;
    let length = i32::from_le_bytes(head);
    // Sisa paket minimum id+type+dua NUL, payload server maksimum 4096.
    if !(10..=4106).contains(&length) {
        return Err(format!("panjang paket Minecraft RCON tidak wajar: {length}"));
    }
    let mut rest = vec![0u8; length as usize];
    stream.read_exact(&mut rest).map_err(|e| format!("gagal baca Minecraft RCON: {e}"))?;
    if rest[rest.len() - 2..] != [0, 0] {
        return Err("paket Minecraft RCON tidak berujung dua NUL".into());
    }
    let id = i32::from_le_bytes(rest[0..4].try_into().unwrap());
    let kind = i32::from_le_bytes(rest[4..8].try_into().unwrap());
    let body = String::from_utf8_lossy(&rest[8..rest.len() - 2])
        .chars().filter(|c| !c.is_control() || *c == '\n').collect();
    Ok((id, kind, body))
}

// ------------------------------------------------------------------ Webhook

/// Kirim JSON ke webhook milik user. URL tidak pernah ikut di pesan error
/// karena path webhook sering memuat token rahasia. Redirect tidak diikuti
/// sama sekali, jadi host yang sudah lolos validasi tidak bisa mengoper
/// permintaan ke alamat metadata.
pub fn send_webhook(url: &str, payload: &Value) -> Result<Value, String> {
    let parsed = validate_webhook_url(url)?;
    // Nama host juga dicek hasil DNS-nya, bukan cuma IP literal.
    // shortcut: ureq me-resolve ulang saat connect, jadi DNS yang berubah di
    // antara dua langkah ini masih bisa lolos. Naikkan ke connect ke IP
    // hasil cek bila UnicTocLite pernah menghadap jaringan tidak tepercaya.
    let addrs: Vec<_> = (parsed.host.as_str(), parsed.port)
        .to_socket_addrs()
        .map_err(|_| "webhook: host tidak ketemu".to_string())?
        .collect();
    if addrs.is_empty() {
        return Err("webhook: host tidak ketemu".into());
    }
    if addrs.iter().any(|a| ip_blocked(a.ip())) {
        return Err("webhook: host mengarah ke alamat metadata atau link-local".into());
    }
    let body = serde_json::to_string(payload).map_err(|e| e.to_string())?;
    if body.len() > 256 * 1024 {
        return Err("webhook: payload kepesaran".into());
    }
    let agent = http_agent(WEBHOOK_TIMEOUT, 0, false);
    let res = agent
        .post(url)
        .header("Content-Type", "application/json")
        .send(body.as_str())
        .map_err(|e| http_err("webhook", e))?;
    let (status, _) = read_response(res, 64 * 1024);
    match status {
        200..=299 => Ok(json!({ "ok": true, "status": status })),
        300..=399 => Err(format!(
            "webhook membalas redirect {status} dan tidak diikuti demi keamanan, pakai URL akhirnya"
        )),
        _ => Err(format!("webhook membalas HTTP {status}")),
    }
}

fn validate_webhook_url(url: &str) -> Result<ParsedUrl, String> {
    let parsed = parse_url(url, &[("http", 80), ("https", 443)], "webhook")?;
    const METADATA_HOSTS: [&str; 6] = [
        "metadata",
        "metadata.google",
        "metadata.google.internal",
        "metadata.azure.internal",
        "instance-data",
        "instance-data-compute",
    ];
    if METADATA_HOSTS.contains(&parsed.host.as_str()) {
        return Err("webhook: host metadata dilarang".into());
    }
    if let Ok(ip) = parsed.host.parse::<IpAddr>() {
        if ip_blocked(ip) {
            return Err("webhook: alamat metadata, link-local, atau 0.0.0.0 dilarang".into());
        }
    }
    Ok(parsed)
}

/// Lokal dan LAN user boleh. Yang ditolak: unspecified, link-local (termasuk
/// metadata cloud 169.254.169.254 dan fd00:ec2::254), multicast, broadcast,
/// dan IP metadata khusus penyedia, termasuk bentuk mapped dan NAT64.
fn ip_blocked(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            o[0] == 0
                || (o[0] == 169 && o[1] == 254)
                || (224..=239).contains(&o[0])
                || o == [255, 255, 255, 255]
                || o == [100, 100, 100, 200]
                || o == [192, 0, 0, 192]
        }
        IpAddr::V6(v6) => {
            let s = v6.segments();
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return ip_blocked(IpAddr::V4(mapped));
            }
            // 64:ff9b::/96 menyisipkan IPv4 di 32 bit terakhir.
            if s[0] == 0x64 && s[1] == 0xff9b && s[2..6] == [0, 0, 0, 0] {
                let o = v6.octets();
                return ip_blocked(IpAddr::from([o[12], o[13], o[14], o[15]]));
            }
            v6.is_unspecified()
                || (s[0] & 0xffc0) == 0xfe80
                || (s[0] & 0xff00) == 0xff00
                || s == [0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x254]
        }
    }
}

// ---------------------------------------------------------------- Keystroke

pub fn valid_key(key: &str) -> bool {
    parse_key(key).is_some()
}

/// Tekan tombol sungguhan di Windows lewat Win32, tanpa shell. Daftar tombol
/// sengaja sempit: huruf, angka, F1-F12, space, enter, esc, tab, panah,
/// numpad, mouse kiri kanan tengah dan roda, plus modifier ctrl, shift, alt.
/// Contoh: "f5", "ctrl+shift+a", "numpad7", "mouseLeft", "mouseWheelUp".
/// Jeda antar tombol diatur pemanggil.
pub fn keystroke(key: &str) -> Result<Value, String> {
    let parsed = parse_key(key).ok_or_else(|| {
        "tombol tidak dikenal: pakai huruf, angka, f1-f12, space, enter, esc, tab, panah, numpad0-numpad9, numpadAdd, numpadSubtract, numpadMultiply, numpadDivide, numpadDecimal, mouseLeft, mouseRight, mouseMiddle, mouseWheelUp, mouseWheelDown, boleh dengan ctrl+ shift+ alt+".to_string()
    })?;
    #[cfg(windows)]
    {
        press_windows(&parsed);
        Ok(json!({ "ok": true, "key": parsed.name }))
    }
    #[cfg(not(windows))]
    {
        let _ = parsed;
        Err(format!(
            "keystroke hanya jalan di Windows, UnicTocLite ini jalan di {}",
            env::consts::OS
        ))
    }
}

#[cfg_attr(not(windows), allow(dead_code))]
struct ParsedKey {
    modifiers: Vec<u8>,
    vk: u8,
    mouse: Option<&'static str>,
    name: String,
}

fn parse_key(key: &str) -> Option<ParsedKey> {
    let text = key.trim().to_ascii_lowercase();
    if text.is_empty() || text.len() > 40 {
        return None;
    }
    let mut parts: Vec<&str> = text.split('+').map(str::trim).collect();
    let main = parts.pop()?;
    let mut modifiers = Vec::new();
    let mut names = Vec::new();
    for part in parts {
        let (vk, name) = match part {
            "ctrl" | "control" => (0x11, "ctrl"),
            "shift" => (0x10, "shift"),
            "alt" => (0x12, "alt"),
            _ => return None,
        };
        if modifiers.contains(&vk) {
            return None;
        }
        modifiers.push(vk);
        names.push(name.to_string());
    }
    // Nama mouse dan numpad dicocokkan sesudah lowercase, jadi mouseLeft
    // dan mouseleft sama. Kode VK numpad Win32: 0x60 sampai 0x69 untuk
    // angka, lalu kali, tambah, separator, kurang, desimal, bagi.
    let mouse = match main {
        "mouseleft" => Some("left"),
        "mouseright" => Some("right"),
        "mousemiddle" => Some("middle"),
        "mousewheelup" => Some("wheelUp"),
        "mousewheeldown" => Some("wheelDown"),
        _ => None,
    };
    let vk = if mouse.is_some() {
        0
    } else {
        match main {
            "space" => 0x20,
            "enter" => 0x0d,
            "esc" | "escape" => 0x1b,
            "tab" => 0x09,
            "left" => 0x25,
            "up" => 0x26,
            "right" => 0x27,
            "down" => 0x28,
            "numpadmultiply" => 0x6a,
            "numpadadd" => 0x6b,
            "numpadseparator" => 0x6c,
            "numpadsubtract" => 0x6d,
            "numpaddecimal" => 0x6e,
            "numpaddivide" => 0x6f,
            "numlock" => 0x90,
            _ if main.len() == 1 && main.as_bytes()[0].is_ascii_alphanumeric() => {
                main.as_bytes()[0].to_ascii_uppercase()
            }
            _ if main.strip_prefix("numpad").map(|n| n.len() == 1 && n.as_bytes()[0].is_ascii_digit()).unwrap_or(false) => {
                0x60 + (main.as_bytes()[6] - b'0')
            }
            _ => {
                let n: u8 = main.strip_prefix('f')?.parse().ok()?;
                if !(1..=12).contains(&n) || main != format!("f{n}") {
                    return None;
                }
                0x70 + n - 1
            }
        }
    };
    names.push(main.to_string());
    Some(ParsedKey {
        modifiers,
        vk,
        mouse,
        name: names.join("+"),
    })
}

#[cfg(windows)]
fn press_windows(key: &ParsedKey) {
    #[link(name = "user32")]
    extern "system" {
        fn keybd_event(vk: u8, scan: u8, flags: u32, extra: usize);
        fn mouse_event(flags: u32, dx: i32, dy: i32, data: i32, extra: usize);
    }
    const KEYUP: u32 = 0x0002;
    const EXTENDED: u32 = 0x0001;
    // Panah dan numpad bagi adalah tombol extended, tanpa flag ini sebagian
    // game membacanya sebagai tombol lain.
    let flags = if (0x25..=0x28).contains(&key.vk) || key.vk == 0x6f {
        EXTENDED
    } else {
        0
    };
    // SAFETY: keybd_event dan mouse_event Win32 menerima kode dan flag
    // biasa, tanpa pointer. Semua nilai dari daftar tertutup parse_key.
    unsafe {
        for m in &key.modifiers {
            keybd_event(*m, 0, 0, 0);
        }
        match key.mouse {
            Some(mouse) => {
                // Flag mouse_event Win32, satu takik roda 120.
                let (down, up, data) = match mouse {
                    "left" => (0x0002, 0x0004, 0),
                    "right" => (0x0008, 0x0010, 0),
                    "middle" => (0x0020, 0x0040, 0),
                    "wheelUp" => (0x0800, 0, 120),
                    _ => (0x0800, 0, -120),
                };
                mouse_event(down, 0, 0, data, 0);
                if up != 0 {
                    std::thread::sleep(Duration::from_millis(40));
                    mouse_event(up, 0, 0, 0, 0);
                }
            }
            None => {
                keybd_event(key.vk, 0, flags, 0);
                std::thread::sleep(Duration::from_millis(40));
                keybd_event(key.vk, 0, flags | KEYUP, 0);
            }
        }
        for m in key.modifiers.iter().rev() {
            keybd_event(*m, 0, KEYUP, 0);
        }
    }
}

// -------------------------------------------------------------- WebSocket

fn ensure_crypto() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        // ring ditandai deprecated karena tanpa post-quantum, tetap dipilih:
        // aws-lc build C berat dan susah di Windows gnu.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

fn ws_connect(url: &str, label: &str, timeout: Duration) -> Result<Ws, String> {
    ensure_crypto();
    let parsed = parse_url(url, &[("ws", 80), ("wss", 443)], label)?;
    let addrs: Vec<_> = (parsed.host.as_str(), parsed.port)
        .to_socket_addrs()
        .map_err(|_| format!("{label}: host {} tidak ketemu", parsed.host))?
        .collect();
    let mut last = String::from("tidak ada alamat");
    let mut stream = None;
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, timeout) {
            Ok(s) => {
                stream = Some(s);
                break;
            }
            Err(e) => last = e.to_string(),
        }
    }
    let stream = stream.ok_or_else(|| {
        format!(
            "{label}: tidak bisa connect ke {}:{} ({last}), aplikasinya jalan?",
            parsed.host, parsed.port
        )
    })?;
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));
    let _ = stream.set_nodelay(true);
    tungstenite::client_tls(url, stream)
        .map(|(ws, _)| ws)
        .map_err(|e| format!("{label}: handshake WebSocket gagal atau timeout: {e}"))
}

fn ws_send(ws: &mut Ws, label: &str, value: &Value) -> Result<(), String> {
    ws.send(Message::Text(value.to_string().into()))
        .map_err(|e| format!("{label}: kirim gagal: {e}"))
}

fn ws_wait(
    ws: &mut Ws,
    label: &str,
    timeout: Duration,
    want: impl FnMut(&Value) -> bool,
) -> Result<Value, String> {
    ws_wait_opt(ws, label, timeout, want)?.ok_or_else(|| {
        format!(
            "{label}: timeout {} detik menunggu balasan",
            timeout.as_secs().max(1)
        )
    })
}

/// Tunggu pesan JSON yang cocok, lewati event lain. Diam sampai batas waktu
/// menghasilkan None, koneksi putus menghasilkan error.
fn ws_wait_opt(
    ws: &mut Ws,
    label: &str,
    timeout: Duration,
    mut want: impl FnMut(&Value) -> bool,
) -> Result<Option<Value>, String> {
    let deadline = Instant::now() + timeout;
    loop {
        let Some(left) = deadline.checked_duration_since(Instant::now()) else {
            return Ok(None);
        };
        if let Some(tcp) = ws_tcp(ws) {
            let _ = tcp.set_read_timeout(Some(left.max(Duration::from_millis(1))));
        }
        let msg = match ws.read() {
            Ok(m) => m,
            Err(tungstenite::Error::Io(e))
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                return Ok(None)
            }
            Err(e) => return Err(format!("{label}: koneksi putus: {e}")),
        };
        let text = match msg {
            Message::Text(t) => t.to_string(),
            Message::Binary(b) => String::from_utf8_lossy(&b).into_owned(),
            Message::Close(_) => return Err(format!("{label}: koneksi ditutup server")),
            _ => continue,
        };
        if let Ok(value) = serde_json::from_str::<Value>(&text) {
            if want(&value) {
                return Ok(Some(value));
            }
        }
    }
}

fn ws_tcp(ws: &Ws) -> Option<&TcpStream> {
    match ws.get_ref() {
        MaybeTlsStream::Plain(s) => Some(s),
        MaybeTlsStream::Rustls(s) => Some(&s.sock),
        _ => None,
    }
}

fn wait_id(ws: &mut Ws, label: &str, id: &str, timeout: Duration) -> Result<Value, String> {
    ws_wait(ws, label, timeout, |v| {
        v.get("id").and_then(Value::as_str) == Some(id)
    })
}

fn check_error_field(value: &Value, label: &str) -> Result<(), String> {
    if let Some(error) = value.get("error").filter(|e| !e.is_null()) {
        let text = error
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(|| error.to_string());
        return Err(format!("{label}: {}", short(&text)));
    }
    if value.get("status").and_then(Value::as_str) == Some("error") {
        return Err(format!("{label}: server membalas status error"));
    }
    Ok(())
}

fn obs_request(ws: &mut Ws, kind: &str, data: Option<Value>) -> Result<Value, String> {
    let id = next_id();
    let mut d = json!({ "requestType": kind, "requestId": id });
    if let Some(data) = data {
        d["requestData"] = data;
    }
    ws_send(ws, "OBS", &json!({ "op": 6, "d": d }))?;
    let res = ws_wait(ws, "OBS", WS_TIMEOUT, |v| {
        v.get("op").and_then(Value::as_u64) == Some(7)
            && v.pointer("/d/requestId").and_then(Value::as_str) == Some(id.as_str())
    })?;
    obs_response_data(&res, kind)
}

fn obs_response_data(value: &Value, kind: &str) -> Result<Value, String> {
    let d = value.get("d").cloned().unwrap_or(Value::Null);
    let status = d.get("requestStatus").cloned().unwrap_or(Value::Null);
    if status.get("result").and_then(Value::as_bool) != Some(true) {
        let code = status.get("code").and_then(Value::as_i64).unwrap_or(0);
        let comment = status
            .get("comment")
            .and_then(Value::as_str)
            .unwrap_or("tanpa keterangan");
        return Err(format!("OBS {kind} gagal (kode {code}): {comment}"));
    }
    Ok(d.get("responseData").cloned().unwrap_or_else(|| json!({})))
}

/// Rumus auth yang sama di OBS v5 dan Streamer.bot.
fn ws_auth(password: &str, salt: &str, challenge: &str) -> String {
    let secret = STANDARD.encode(Sha256::digest(format!("{password}{salt}")));
    STANDARD.encode(Sha256::digest(format!("{secret}{challenge}")))
}

fn voicemod_messages(action: &str, value: &str) -> Result<Vec<(&'static str, Value)>, String> {
    let value = value.trim();
    let need = |what: &str| -> Result<&str, String> {
        if value.is_empty() || value.chars().count() > 300 || value.chars().any(char::is_control) {
            Err(format!("Voicemod: {what} kosong atau tidak wajar"))
        } else {
            Ok(value)
        }
    };
    Ok(match action {
        "loadVoice" | "voice" => vec![("loadVoice", json!({ "voiceID": need("voiceID")? }))],
        "nofx" => vec![("loadVoice", json!({ "voiceID": "nofx" }))],
        "toggleVoiceChanger" => vec![("toggleVoiceChanger", json!({}))],
        "toggleHearMyVoice" => vec![("toggleHearMyVoice", json!({}))],
        "toggleBackground" => vec![("toggleBackground", json!({}))],
        "playMeme" | "sound" => vec![(
            "playMeme",
            json!({ "FileName": need("nama file sound")?, "IsKeyDown": true }),
        )],
        "beep" | "bleep" | "setBeepSound" => match value.to_ascii_lowercase().as_str() {
            "" => vec![
                ("setBeepSound", json!({ "badLanguage": 1 })),
                ("setBeepSound", json!({ "badLanguage": 0 })),
            ],
            "1" | "on" | "true" => vec![("setBeepSound", json!({ "badLanguage": 1 }))],
            "0" | "off" | "false" => vec![("setBeepSound", json!({ "badLanguage": 0 }))],
            _ => return Err("Voicemod beep: value kosong, on, atau off".into()),
        },
        "beepOn" | "bleepOn" => vec![("setBeepSound", json!({ "badLanguage": 1 }))],
        "beepOff" | "bleepOff" => vec![("setBeepSound", json!({ "badLanguage": 0 }))],
        _ => {
            return Err(
                "aksi Voicemod tidak dikenal: loadVoice, nofx, toggleVoiceChanger, toggleHearMyVoice, toggleBackground, playMeme, beep"
                    .into(),
            )
        }
    })
}

// -------------------------------------------------------------------- HTTP

fn http_agent(timeout: Duration, max_redirects: u32, use_proxy: bool) -> ureq::Agent {
    ensure_crypto();
    let mut builder = ureq::Agent::config_builder()
        .timeout_global(Some(timeout))
        .http_status_as_error(false)
        .max_redirects(max_redirects)
        .user_agent("UnicTocLite/0.1");
    if !use_proxy {
        // Webhook langsung, supaya validasi host dan DNS di atas berarti.
        builder = builder.proxy(None);
    }
    builder.build().into()
}

fn read_response(mut res: ureq::http::Response<ureq::Body>, limit: u64) -> (u16, String) {
    let status = res.status().as_u16();
    let body = res
        .body_mut()
        .with_config()
        .limit(limit)
        .read_to_string()
        .unwrap_or_default();
    (status, body)
}

/// Error ureq dipetakan sendiri karena sebagian varian membawa URL utuh,
/// dan URL webhook bisa memuat token.
fn http_err(label: &str, e: ureq::Error) -> String {
    match e {
        ureq::Error::Timeout(_) => format!("{label}: timeout"),
        ureq::Error::HostNotFound => format!("{label}: host tidak ketemu"),
        ureq::Error::Io(e) => format!("{label}: koneksi gagal ({e})"),
        ureq::Error::StatusCode(c) => format!("{label}: HTTP {c}"),
        ureq::Error::Tls(_) | ureq::Error::Rustls(_) => {
            format!("{label}: TLS gagal, sertifikat server tidak tepercaya")
        }
        _ => format!("{label}: permintaan gagal"),
    }
}

fn spotify_error(status: u16, body: &str) -> String {
    let value: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    // Endpoint token: {"error":"invalid_grant","error_description":"..."}
    // Web API: {"error":{"status":403,"message":"..."}}
    let detail = value
        .pointer("/error/message")
        .and_then(Value::as_str)
        .or_else(|| value.get("error_description").and_then(Value::as_str))
        .or_else(|| value.get("error").and_then(Value::as_str))
        .unwrap_or("tanpa keterangan");
    let hint = match status {
        401 => " (login ulang Spotify)",
        403 => " (queue dan skip butuh Spotify Premium)",
        404 => " (tidak ada device Spotify aktif, putar lagu dulu di aplikasi Spotify)",
        429 => " (kena batas Spotify, tunggu sebentar)",
        _ => "",
    };
    format!("Spotify HTTP {status}: {}{hint}", short(detail))
}

fn token_from_response(
    value: &Value,
    old_refresh: Option<String>,
) -> Result<SpotifyToken, String> {
    let access = value
        .get("access_token")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or("balasan Spotify tanpa access_token")?;
    Ok(SpotifyToken {
        access_token: access.to_string(),
        refresh_token: value
            .get("refresh_token")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or(old_refresh),
        expires_at: now_secs()
            + value
                .get("expires_in")
                .and_then(Value::as_u64)
                .unwrap_or(3600),
        scope: value
            .get("scope")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
    })
}

fn load_spotify(path: &PathBuf) -> Option<SpotifyToken> {
    serde_json::from_str(&fs::read_to_string(path).ok()?).ok()
}

fn valid_spotify_uri(uri: &str) -> bool {
    let Some(id) = uri
        .strip_prefix("spotify:track:")
        .or_else(|| uri.strip_prefix("spotify:episode:"))
    else {
        return false;
    };
    (10..=40).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_alphanumeric())
}

fn pkce_challenge(verifier: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(verifier))
}

fn random_urlsafe(bytes: usize) -> Result<String, String> {
    let mut buf = vec![0u8; bytes];
    getrandom::fill(&mut buf).map_err(|_| "sumber acak sistem gagal".to_string())?;
    Ok(URL_SAFE_NO_PAD.encode(buf))
}

fn ct_eq(a: &str, b: &str) -> bool {
    a.len() == b.len()
        && a.bytes()
            .zip(b.bytes())
            .fold(0u8, |acc, (x, y)| acc | (x ^ y))
            == 0
}

// --------------------------------------------------------------------- URL

struct ParsedUrl {
    host: String,
    port: u16,
}

/// Parser sempit yang disengaja: skema dari daftar, tanpa kredensial, tanpa
/// fragment, backslash, spasi, atau bentuk IP aneh yang dibaca beda oleh
/// resolver sistem (desimal utuh, heksadesimal, oktal).
fn parse_url(url: &str, schemes: &[(&str, u16)], label: &str) -> Result<ParsedUrl, String> {
    let bad = |why: &str| format!("{label}: URL tidak wajar ({why})");
    if url.is_empty()
        || url.len() > 2048
        || url.chars().any(|c| c.is_control() || c.is_whitespace())
        || url.contains('\\')
        || url.contains('#')
    {
        return Err(bad("kosong, kepanjangan, atau ada spasi, backslash, fragment"));
    }
    let (scheme, rest) = url.split_once("://").ok_or_else(|| bad("tanpa skema"))?;
    let scheme = scheme.to_ascii_lowercase();
    let default_port = schemes
        .iter()
        .find(|(s, _)| *s == scheme)
        .map(|(_, p)| *p)
        .ok_or_else(|| {
            format!(
                "{label}: skema harus {}",
                schemes
                    .iter()
                    .map(|(s, _)| *s)
                    .collect::<Vec<_>>()
                    .join(" atau ")
            )
        })?;
    let authority = rest.split(['/', '?']).next().unwrap_or("");
    if authority.contains('@') {
        return Err(bad("kredensial di URL dilarang, pakai env"));
    }
    let (host, port) = if let Some(inner) = authority.strip_prefix('[') {
        let (ip, after) = inner.split_once(']').ok_or_else(|| bad("IPv6 tanpa ]"))?;
        if ip.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(bad("IPv6 tidak sah"));
        }
        (ip.to_ascii_lowercase(), parse_port(after, default_port, label)?)
    } else {
        let (host, after) = match authority.split_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (authority, None),
        };
        let port = match after {
            Some(p) => parse_port(&format!(":{p}"), default_port, label)?,
            None => default_port,
        };
        (host.to_ascii_lowercase(), port)
    };
    let host = host.strip_suffix('.').unwrap_or(&host).to_string();
    if host.is_empty() {
        return Err(bad("tanpa host"));
    }
    if host.parse::<IpAddr>().is_err() {
        let numeric = host.bytes().all(|b| b.is_ascii_digit() || b == b'.')
            || host.strip_prefix("0x").is_some_and(|h| {
                !h.is_empty() && h.bytes().all(|b| b.is_ascii_hexdigit())
            });
        if numeric {
            return Err(bad("bentuk IP tidak baku"));
        }
        let labels_ok = host.len() <= 253
            && host.split('.').all(|l| {
                !l.is_empty()
                    && l.len() <= 63
                    && !l.starts_with('-')
                    && !l.ends_with('-')
                    && l.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            });
        if !labels_ok {
            return Err(bad("nama host tidak sah, IDN pakai punycode"));
        }
    }
    Ok(ParsedUrl { host, port })
}

fn parse_port(after: &str, default: u16, label: &str) -> Result<u16, String> {
    if after.is_empty() {
        return Ok(default);
    }
    let text = after
        .strip_prefix(':')
        .ok_or_else(|| format!("{label}: URL tidak wajar (port)"))?;
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("{label}: URL tidak wajar (port)"));
    }
    match text.parse::<u16>() {
        Ok(0) | Err(_) => Err(format!("{label}: URL tidak wajar (port)")),
        Ok(p) => Ok(p),
    }
}

fn redact_url(url: &str) -> String {
    if let Some((scheme, rest)) = url.split_once("://") {
        let authority_end = rest.find(['/', '?']).unwrap_or(rest.len());
        if let Some(at) = rest[..authority_end].rfind('@') {
            return format!("{scheme}://***@{}", &rest[at + 1..]);
        }
    }
    url.to_string()
}

fn url_encode(text: &str) -> String {
    let mut out = String::new();
    for b in text.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

// ------------------------------------------------------------------ Umum

fn clean_name(text: &str, what: &str) -> Result<String, String> {
    let text = text.trim();
    if text.is_empty() || text.chars().count() > 200 || text.chars().any(char::is_control) {
        return Err(format!("{what} kosong atau tidak wajar"));
    }
    Ok(text.to_string())
}

fn env_var(name: &str) -> Option<String> {
    env::var(name).ok().filter(|v| !v.is_empty())
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn next_id() -> String {
    static N: AtomicU64 = AtomicU64::new(1);
    format!("unictoclite-{}-{}", std::process::id(), N.fetch_add(1, Ordering::Relaxed))
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn short(text: &str) -> &str {
    let mut end = text.len().min(200);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    fn blank() -> Integrations {
        let mut i = Integrations::new();
        i.obs_password = None;
        i.streamerbot_password = None;
        i.voicemod_url = None;
        i.voicemod_key = None;
        i.minecraft_addr = None;
        i.minecraft_password = None;
        i.spotify_client_id = None;
        *lock(&i.spotify) = None;
        i
    }

    /// Server WebSocket tiruan di 127.0.0.1, skripnya ditulis tiap tes.
    fn mock_ws(
        script: impl FnOnce(&mut WebSocket<TcpStream>) + Send + 'static,
    ) -> (String, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("ws://{}/", listener.local_addr().unwrap());
        let handle = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut ws = tungstenite::accept(stream).unwrap();
            script(&mut ws);
        });
        (url, handle)
    }

    fn recv(ws: &mut WebSocket<TcpStream>) -> Value {
        loop {
            match ws.read().unwrap() {
                Message::Text(t) => return serde_json::from_str(&t).unwrap(),
                Message::Close(_) => panic!("klien menutup lebih awal"),
                _ => continue,
            }
        }
    }

    fn send(ws: &mut WebSocket<TcpStream>, value: Value) {
        ws.send(Message::Text(value.to_string().into())).unwrap();
    }

    #[test]
    fn auth_obs_dan_streamerbot_sesuai_rumus() {
        // Vektor dihitung di luar Rust: base64(sha256("secretsalt")) lalu
        // base64(sha256(hasil + "challenge")).
        assert_eq!(
            ws_auth("secret", "salt", "challenge"),
            "39cfhx7et2iyoMZvoQ6o3OPLNSKgtMmy48GQ7jnvsdE="
        );
    }

    #[test]
    fn obs_scenes_dengan_auth_dan_event_di_tengah() {
        let (url, server) = mock_ws(|ws| {
            send(ws, json!({ "op": 0, "d": {
                "obsStudioVersion": "31.0.0", "obsWebSocketVersion": "5.5.2",
                "rpcVersion": 1,
                "authentication": { "challenge": "challenge", "salt": "salt" },
            }}));
            let identify = recv(ws);
            assert_eq!(identify["op"], 1);
            assert_eq!(identify["d"]["rpcVersion"], 1);
            assert_eq!(
                identify["d"]["authentication"],
                "39cfhx7et2iyoMZvoQ6o3OPLNSKgtMmy48GQ7jnvsdE="
            );
            send(ws, json!({ "op": 2, "d": { "negotiatedRpcVersion": 1 } }));
            let req = recv(ws);
            assert_eq!(req["op"], 6);
            assert_eq!(req["d"]["requestType"], "GetSceneList");
            // Event yang menyela harus dilewati, bukan dianggap balasan.
            send(ws, json!({ "op": 5, "d": { "eventType": "SceneListChanged" } }));
            send(ws, json!({ "op": 7, "d": {
                "requestType": "GetSceneList",
                "requestId": req["d"]["requestId"].clone(),
                "requestStatus": { "result": true, "code": 100 },
                "responseData": {
                    "currentProgramSceneName": "Live",
                    "scenes": [{ "sceneName": "Live" }, { "sceneName": "BRB" }],
                },
            }}));
        });
        let mut i = blank();
        i.obs_url = url;
        i.obs_password = Some("secret".into());
        let scenes = i.obs_scenes().unwrap();
        assert_eq!(scenes["currentProgramSceneName"], "Live");
        assert_eq!(scenes["scenes"].as_array().unwrap().len(), 2);
        server.join().unwrap();
    }

    #[test]
    fn obs_source_dua_request_berurutan() {
        let (url, server) = mock_ws(|ws| {
            send(ws, json!({ "op": 0, "d": { "rpcVersion": 1 } }));
            let identify = recv(ws);
            assert!(identify["d"].get("authentication").is_none());
            send(ws, json!({ "op": 2, "d": { "negotiatedRpcVersion": 1 } }));
            let first = recv(ws);
            assert_eq!(first["d"]["requestType"], "GetSceneItemId");
            assert_eq!(first["d"]["requestData"]["sceneName"], "Live");
            assert_eq!(first["d"]["requestData"]["sourceName"], "Kamera");
            send(ws, json!({ "op": 7, "d": {
                "requestType": "GetSceneItemId",
                "requestId": first["d"]["requestId"].clone(),
                "requestStatus": { "result": true, "code": 100 },
                "responseData": { "sceneItemId": 12 },
            }}));
            let second = recv(ws);
            assert_eq!(second["d"]["requestType"], "SetSceneItemEnabled");
            assert_eq!(second["d"]["requestData"]["sceneItemId"], 12);
            assert_eq!(second["d"]["requestData"]["sceneItemEnabled"], false);
            send(ws, json!({ "op": 7, "d": {
                "requestType": "SetSceneItemEnabled",
                "requestId": second["d"]["requestId"].clone(),
                "requestStatus": { "result": true, "code": 100 },
            }}));
        });
        let mut i = blank();
        i.obs_url = url;
        let out = i.obs_source("Live", "Kamera", false).unwrap();
        assert_eq!(out["sceneItemId"], 12);
        assert_eq!(out["visible"], false);
        server.join().unwrap();
    }

    #[test]
    fn obs_error_dan_password_hilang_jelas() {
        let err = obs_response_data(
            &json!({ "op": 7, "d": { "requestStatus": {
                "result": false, "code": 600, "comment": "No scene was found" } } }),
            "SetCurrentProgramScene",
        )
        .unwrap_err();
        assert!(err.contains("600") && err.contains("No scene"), "{err}");

        let (url, server) = mock_ws(|ws| {
            send(ws, json!({ "op": 0, "d": {
                "rpcVersion": 1,
                "authentication": { "challenge": "c", "salt": "s" },
            }}));
        });
        let mut i = blank();
        i.obs_url = url;
        assert!(i.obs_scenes().unwrap_err().contains("OBS_WEBSOCKET_PASSWORD"));
        server.join().unwrap();
    }

    #[test]
    fn streamerbot_auth_lalu_doaction() {
        let (url, server) = mock_ws(|ws| {
            send(ws, json!({
                "request": "Hello", "info": { "instanceId": "x" },
                "authentication": { "salt": "salt", "challenge": "challenge" },
            }));
            let auth = recv(ws);
            assert_eq!(auth["request"], "Authenticate");
            assert_eq!(
                auth["authentication"],
                "39cfhx7et2iyoMZvoQ6o3OPLNSKgtMmy48GQ7jnvsdE="
            );
            send(ws, json!({ "id": auth["id"].clone(), "status": "ok" }));
            let req = recv(ws);
            assert_eq!(req["request"], "DoAction");
            assert_eq!(req["action"]["name"], "Ledakan");
            assert_eq!(req["args"]["user"], "penonton");
            assert_eq!(req["args"]["coins"], 99);
            send(ws, json!({ "id": req["id"].clone(), "status": "ok" }));
        });
        let mut i = blank();
        i.streamerbot_url = url;
        i.streamerbot_password = Some("secret".into());
        let out = i
            .streamerbot_action("Ledakan", &json!({ "user": "penonton", "coins": 99 }))
            .unwrap();
        assert_eq!(out["ok"], true);
        server.join().unwrap();
        assert!(i.streamerbot_action("X", &json!([1])).is_err());
    }

    #[test]
    fn voicemod_register_lalu_load_voice() {
        let (url, server) = mock_ws(|ws| {
            let register = recv(ws);
            assert_eq!(register["action"], "registerClient");
            assert_eq!(register["payload"]["clientKey"], "kunci-user");
            send(ws, json!({ "id": register["id"].clone(), "action": "registerClient", "payload": {} }));
            let req = recv(ws);
            assert_eq!(req["action"], "loadVoice");
            assert_eq!(req["payload"]["voiceID"], "robot");
            send(ws, json!({ "id": req["id"].clone(), "action": "loadVoice", "payload": {} }));
        });
        let mut i = blank();
        i.voicemod_url = Some(url);
        i.voicemod_key = Some("kunci-user".into());
        let out = i.voicemod_action("loadVoice", "robot").unwrap();
        assert_eq!(out["acknowledged"], true);
        server.join().unwrap();
    }

    #[test]
    fn pemetaan_voicemod() {
        assert_eq!(voicemod_messages("nofx", "").unwrap()[0].1["voiceID"], "nofx");
        let meme = voicemod_messages("playMeme", "airhorn.mp3").unwrap();
        assert_eq!(meme[0].0, "playMeme");
        assert_eq!(meme[0].1["FileName"], "airhorn.mp3");
        assert_eq!(meme[0].1["IsKeyDown"], true);
        assert_eq!(voicemod_messages("beep", "").unwrap().len(), 2);
        assert_eq!(voicemod_messages("beep", "on").unwrap()[0].1["badLanguage"], 1);
        for toggle in ["toggleVoiceChanger", "toggleHearMyVoice", "toggleBackground"] {
            assert_eq!(voicemod_messages(toggle, "").unwrap()[0].0, toggle);
        }
        assert!(voicemod_messages("stopAllMemeSounds", "").is_err());
        assert!(voicemod_messages("loadVoice", "  ").is_err());
        assert!(voicemod_messages("beep", "sebentar").is_err());
    }

    #[test]
    fn pkce_vektor_rfc7636_dan_state() {
        assert_eq!(
            pkce_challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        );
        let mut i = blank();
        assert!(i.spotify_login_url("http://127.0.0.1:3000/cb").is_err());
        i.spotify_client_id = Some("client-123".into());
        let url = i
            .spotify_login_url("http://127.0.0.1:3000/api/spotify/callback")
            .unwrap();
        assert!(url.starts_with("https://accounts.spotify.com/authorize?"));
        assert!(url.contains("code_challenge_method=S256"));
        assert!(url.contains("redirect_uri=http%3A%2F%2F127.0.0.1%3A3000%2Fapi%2Fspotify%2Fcallback"));
        let verifier = lock(&i.pkce).as_ref().unwrap().verifier.clone();
        assert!((43..=128).contains(&verifier.len()));
        assert!(!url.contains(&verifier), "verifier tidak boleh ikut ke URL");
        // State salah ditolak tanpa jaringan, dan verifier ikut hangus.
        assert!(i.spotify_callback("code", "state-palsu", "http://127.0.0.1:3000/cb").is_err());
        assert!(lock(&i.pkce).is_none());
    }

    #[test]
    fn token_spotify_refresh_dan_file() {
        let fresh = token_from_response(
            &json!({ "access_token": "baru", "expires_in": 3600, "scope": "s" }),
            Some("refresh-lama".into()),
        )
        .unwrap();
        assert_eq!(fresh.refresh_token.as_deref(), Some("refresh-lama"));
        assert!(token_from_response(&json!({}), None).is_err());
        assert!(spotify_error(403, r#"{"error":{"status":403,"message":"Premium required"}}"#)
            .contains("Premium"));
        assert!(spotify_error(400, r#"{"error":"invalid_grant","error_description":"habis"}"#)
            .contains("habis"));
        assert!(valid_spotify_uri("spotify:track:4uLU6hMCjMI75M1A2tKUQC"));
        assert!(!valid_spotify_uri("spotify:track:../x"));
        assert!(!valid_spotify_uri("https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC"));

        let dir = env::temp_dir().join(format!("unictoclite-spotify-test-{}", std::process::id()));
        let mut i = blank();
        i.spotify_token_file = dir.join("token.json");
        i.save_spotify(&fresh).unwrap();
        assert_eq!(load_spotify(&i.spotify_token_file).unwrap().access_token, "baru");
        *lock(&i.spotify) = Some(fresh);
        let status = i.spotify_status().to_string();
        assert!(!status.contains("baru") && !status.contains("refresh-lama"));
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn validasi_webhook() {
        for ok in [
            "https://discord.com/api/webhooks/1/abc",
            "http://127.0.0.1:9000/hook",
            "http://localhost/hook",
            "http://192.168.1.20:8123/api",
            "http://[::1]:9000/x",
        ] {
            assert!(validate_webhook_url(ok).is_ok(), "{ok}");
        }
        for bad in [
            "file:///etc/passwd",
            "gopher://example.com/",
            "https://user:pass@example.com/hook",
            "http://169.254.169.254/latest/meta-data/",
            "http://169.254.169.254./latest/",
            "http://metadata.google.internal/",
            "http://0.0.0.0/",
            "http://0.1.2.3/",
            "http://[::]/",
            "http://[fe80::1]/",
            "http://[fd00:ec2::254]/",
            "http://[::ffff:169.254.169.254]/",
            "http://[64:ff9b::a9fe:a9fe]/",
            "http://100.100.100.200/",
            "http://2852039166/",
            "http://0xa9fea9fe/",
            "http://0251.0376.0251.0376/",
            "http://example.com:0/",
            "http://example.com:99999/",
            "http://exa mple.com/",
            "https://example.com\\@169.254.169.254/",
            "http:///tanpa-host",
        ] {
            assert!(validate_webhook_url(bad).is_err(), "{bad}");
        }
    }

    fn mock_http(response: &'static str) -> (String, std::thread::JoinHandle<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/hook/rahasia", listener.local_addr().unwrap());
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut data = Vec::new();
            let mut buf = [0u8; 1024];
            loop {
                let n = stream.read(&mut buf).unwrap();
                if n == 0 {
                    break;
                }
                data.extend_from_slice(&buf[..n]);
                let text = String::from_utf8_lossy(&data).into_owned();
                if let Some(pos) = text.find("\r\n\r\n") {
                    let len = text[..pos]
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .map(|v| v.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    if data.len() >= pos + 4 + len {
                        break;
                    }
                }
            }
            stream.write_all(response.as_bytes()).unwrap();
            String::from_utf8_lossy(&data).into_owned()
        });
        (url, handle)
    }

    #[test]
    fn webhook_kirim_json_dan_tolak_redirect() {
        let (url, server) = mock_http("HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n");
        let out = send_webhook(&url, &json!({ "event": "gift", "coins": 99 })).unwrap();
        assert_eq!(out["status"], 204);
        let request = server.join().unwrap();
        assert!(request.starts_with("POST /hook/rahasia"), "{request}");
        assert!(request.to_ascii_lowercase().contains("content-type: application/json"));
        assert!(request.contains(r#"{"coins":99,"event":"gift"}"#) || request.contains("\"coins\":99"));

        let (url, server) = mock_http(
            "HTTP/1.1 302 Found\r\nLocation: http://169.254.169.254/latest/\r\nContent-Length: 0\r\n\r\n",
        );
        let err = send_webhook(&url, &json!({})).unwrap_err();
        assert!(err.contains("redirect"), "{err}");
        assert!(!err.contains("rahasia"), "token di path tidak boleh bocor: {err}");
        server.join().unwrap();
    }

    #[test]
    fn tombol_terbatas() {
        for ok in ["a", "Z", "0", "9", "f1", "F12", "space", "enter", "esc", "escape",
                   "tab", "up", "down", "left", "right", "ctrl+a", "ctrl+shift+f5", "alt+tab",
                   "numpad0", "numpad9", "numpadAdd", "numpadSubtract", "numpadMultiply",
                   "numpadDivide", "numpadDecimal", "numlock", "mouseLeft", "mouseRight",
                   "mouseMiddle", "mouseWheelUp", "mouseWheelDown", "shift+mouseLeft",
                   "ctrl+numpad7"] {
            assert!(valid_key(ok), "{ok}");
        }
        for bad in ["", "f13", "f0", "f05", "win+r", "ctrl+ctrl+a", "ctrl+", "+a", "a+b",
                    "delete", "semicolon", ";", "ctrl+alt+shift+win+a", "rm -rf",
                    "numpad10", "numpad", "mouse", "mouseBack", "wheel"] {
            assert!(!valid_key(bad), "{bad}");
        }
        assert_eq!(parse_key("ctrl+shift+A").unwrap().name, "ctrl+shift+a");
        assert_eq!(parse_key("f5").unwrap().vk, 0x74);
        assert_eq!(parse_key("numpad7").unwrap().vk, 0x67);
        assert_eq!(parse_key("numpadDivide").unwrap().vk, 0x6f);
        assert_eq!(parse_key("mouseWheelDown").unwrap().mouse, Some("wheelDown"));
        #[cfg(not(windows))]
        assert!(keystroke("f5").unwrap_err().contains("Windows"));
        assert!(keystroke("win+r").is_err());
    }

    #[test]
    fn minecraft_rcon_mock_tcp() {
        // Server tiruan bicara protokol wiki: login type 3 dibalas type 2,
        // perintah type 2 dibalas dua potongan type 0, lalu penanda type 200.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            assert_eq!(rcon_read(&mut stream).unwrap(), (1, 3, "rahasia-rcon".into()));
            rcon_write(&mut stream, 1, 2, "").unwrap();
            assert_eq!(rcon_read(&mut stream).unwrap(), (2, 2, "say halo".into()));
            assert_eq!(rcon_read(&mut stream).unwrap(), (3, 200, "".into()));
            rcon_write(&mut stream, 2, 0, "[Server] ha").unwrap();
            rcon_write(&mut stream, 2, 0, "lo").unwrap();
            rcon_write(&mut stream, 3, 0, "Unknown request c8").unwrap();
            // Koneksi kedua: kata sandi salah dibalas id -1.
            let (mut stream, _) = listener.accept().unwrap();
            assert_eq!(rcon_read(&mut stream).unwrap().1, 3);
            rcon_write(&mut stream, -1, 2, "").unwrap();
        });
        let mut i = blank();
        i.minecraft_addr = Some(addr);
        i.minecraft_password = Some("rahasia-rcon".into());
        let out = i.minecraft_command("say halo").unwrap();
        assert_eq!(out["output"], "[Server] halo");
        assert!(!i.status().to_string().contains("rahasia-rcon"));
        assert!(i.minecraft_command("say x").unwrap_err().contains("ditolak"));
        server.join().unwrap();
        for bad in ["", "say a\nop budi", "say a\rop budi", "say a\u{0}b", "say halo \u{1f600}"] {
            assert!(validate_rcon_command(bad).is_err(), "{bad:?}");
        }
        assert!(validate_rcon_command("time set 0").is_ok());
        assert!(blank().minecraft_command("list").unwrap_err().contains("belum diatur"));
    }

    #[test]
    fn status_tanpa_secret() {
        let mut i = blank();
        i.obs_url = "ws://user:pass@127.0.0.1:4455".into();
        i.obs_password = Some("password-obs".into());
        i.voicemod_key = Some("kunci-voicemod".into());
        let text = i.status().to_string();
        for secret in ["password-obs", "kunci-voicemod", "user:pass"] {
            assert!(!text.contains(secret), "{text}");
        }
        assert!(text.contains("\"passwordSet\":true"));
    }
}
