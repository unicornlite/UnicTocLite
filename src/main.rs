// UnicTocLite: toolkit TikTok LIVE lokal dalam satu binary.
// Server HTTP memakai std saja (thread per koneksi), event real-time lewat SSE.
// Frontend di-embed. File lokal: config.json, data penonton/sesi, dan sounds/.

#![recursion_limit = "256"]

mod euler;
mod integrations;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const INDEX_HTML: &str = include_str!("../static/index.html");
const OVERLAY_HTML: &str = include_str!("../static/overlay.html");
const MAX_EVENTS: usize = 200;
const MAX_BODY: usize = 256 * 1024;
const MAX_CONFIG_BODY: usize = 1024 * 1024;
const MAX_SOUND_BODY: usize = 10 * 1024 * 1024;
const MAX_MEDIA_BODY: usize = 25 * 1024 * 1024;
const GOAL_NAMES: &[&str] = &[
    "likes", "follows", "gifts", "coins", "shares", "viewers", "subs", "points", "custom1",
    "custom2", "custom3",
];
const EVENT_KINDS: &[&str] = &[
    "chat", "gift", "like", "follow", "share", "member", "roomUser", "subscribe", "system",
];

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn truncate_text(s: &str, max: usize) -> String {
    s.chars().filter(|c| !c.is_control()).take(max).collect()
}

fn clean_list(items: Vec<String>, max_items: usize, max_len: usize) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for item in items {
        let item = truncate_text(item.trim(), max_len);
        if !item.is_empty() && !out.iter().any(|x| x.eq_ignore_ascii_case(&item)) {
            out.push(item);
        }
        if out.len() >= max_items {
            break;
        }
    }
    out
}

fn valid_http_url(url: &str) -> bool {
    let Some(rest) = url.strip_prefix("http://").or_else(|| url.strip_prefix("https://")) else {
        return false;
    };
    let host = rest.split(['/', '?', '#']).next().unwrap_or("");
    url.len() <= 2048
        && !host.is_empty()
        && host.chars().any(|c| c.is_ascii_alphanumeric())
        && !url.chars().any(|c| c.is_control() || c.is_whitespace())
}

/// Nama file bunyi yang aman: satu segmen path, ekstensi audio dikenal,
/// tanpa file tersembunyi dan tanpa karakter aneh. Dipakai upload, hapus,
/// config, dan penyajian file, jadi aturan traversal cuma ada di satu tempat.
fn safe_file_name(raw: &str, extensions: &[&str]) -> Option<String> {
    let name = raw.trim();
    if name.is_empty()
        || name.len() > 100
        || name.starts_with('.')
        || name.contains("..")
        || !name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    {
        return None;
    }
    let (stem, ext) = name.rsplit_once('.')?;
    if stem.is_empty() || !extensions.contains(&ext.to_ascii_lowercase().as_str()) {
        return None;
    }
    Some(name.to_string())
}

fn safe_sound_name(raw: &str) -> Option<String> {
    safe_file_name(raw, &["mp3", "wav", "ogg", "m4a", "webm"])
}

fn safe_media_name(raw: &str) -> Option<String> {
    safe_file_name(raw, &["png", "jpg", "jpeg", "gif", "webp", "mp4", "webm"])
}

fn media_content_type(name: &str) -> &'static str {
    match name.rsplit('.').next().unwrap_or("").to_ascii_lowercase().as_str() {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        _ => "application/octet-stream",
    }
}

fn sound_content_type(name: &str) -> &'static str {
    match name.rsplit('.').next().unwrap_or("").to_ascii_lowercase().as_str() {
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "ogg" => "audio/ogg",
        "m4a" => "audio/mp4",
        "webm" => "audio/webm",
        _ => "application/octet-stream",
    }
}

// ---------- Config ----------

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Goal {
    pub target: u64,
    pub enabled: bool,
    pub title: String,
    pub on_complete: String,
    pub style: String,
    /// Nilai goal custom dan poll. Goal standar nilainya dari counters,
    /// dan ubah manual goal standar menggerakkan counter-nya langsung.
    pub value: i64,
    pub reset_on_new_stream: bool,
    pub poll_options: Vec<String>,
    pub poll_votes: Vec<u64>,
}
impl Default for Goal {
    fn default() -> Self {
        Self {
            target: 100,
            enabled: true,
            title: String::new(),
            on_complete: "keep".into(),
            style: "default".into(),
            value: 0,
            reset_on_new_stream: false,
            poll_options: Vec::new(),
            poll_votes: Vec::new(),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Goals {
    pub likes: Goal,
    pub follows: Goal,
    pub gifts: Goal,
    pub coins: Goal,
    pub shares: Goal,
    pub viewers: Goal,
    pub subs: Goal,
    pub points: Goal,
    pub custom1: Goal,
    pub custom2: Goal,
    pub custom3: Goal,
}
impl Default for Goals {
    fn default() -> Self {
        let g = |target: u64, title: &str, enabled: bool| Goal {
            target,
            title: title.into(),
            enabled,
            ..Goal::default()
        };
        Self {
            likes: g(10_000, "Likes", true),
            follows: g(50, "Follow baru", true),
            gifts: g(20, "Gift", true),
            coins: g(1_000, "Koin", true),
            shares: g(25, "Share", true),
            viewers: g(200, "Penonton", true),
            subs: g(10, "Subscriber baru", true),
            points: g(10_000, "Poin terkumpul", true),
            custom1: g(100, "Custom 1", false),
            custom2: g(100, "Custom 2", false),
            custom3: g(100, "Custom 3", false),
        }
    }
}
impl Goals {
    fn get(&self, name: &str) -> Option<&Goal> {
        Some(match name {
            "likes" => &self.likes,
            "follows" => &self.follows,
            "gifts" => &self.gifts,
            "coins" => &self.coins,
            "shares" => &self.shares,
            "viewers" => &self.viewers,
            "subs" => &self.subs,
            "points" => &self.points,
            "custom1" => &self.custom1,
            "custom2" => &self.custom2,
            "custom3" => &self.custom3,
            _ => return None,
        })
    }
    fn get_mut(&mut self, name: &str) -> Option<&mut Goal> {
        Some(match name {
            "likes" => &mut self.likes,
            "follows" => &mut self.follows,
            "gifts" => &mut self.gifts,
            "coins" => &mut self.coins,
            "shares" => &mut self.shares,
            "viewers" => &mut self.viewers,
            "subs" => &mut self.subs,
            "points" => &mut self.points,
            "custom1" => &mut self.custom1,
            "custom2" => &mut self.custom2,
            "custom3" => &mut self.custom3,
            _ => return None,
        })
    }
}

fn goal_default_title(name: &str) -> &'static str {
    match name {
        "likes" => "Likes",
        "follows" => "Follow baru",
        "gifts" => "Gift",
        "coins" => "Koin",
        "shares" => "Share",
        "viewers" => "Penonton",
        "subs" => "Subscriber baru",
        "points" => "Poin terkumpul",
        "custom1" => "Custom 1",
        "custom2" => "Custom 2",
        _ => "Custom 3",
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Command {
    pub trigger: String,
    pub response: String,
    pub cooldown_sec: u64,
    pub cost: u64,
    pub enabled: bool,
}
impl Default for Command {
    fn default() -> Self {
        Self { trigger: String::new(), response: String::new(), cooldown_sec: 5, cost: 0, enabled: true }
    }
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct GiftTrigger {
    pub gift_name: String,
    pub sound: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Alerts {
    pub sound_enabled: bool,
    pub tts_enabled: bool,
    pub tts_chat: bool,
    pub tts_gift: bool,
    pub tts_follow: bool,
}
impl Default for Alerts {
    fn default() -> Self {
        Self { sound_enabled: true, tts_enabled: true, tts_chat: false, tts_gift: true, tts_follow: true }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct TtsConfig {
    pub voice: String,
    pub rate: f64,
    pub pitch: f64,
    pub volume: f64,
    pub max_length: usize,
    pub cooldown_ms: u64,
    pub banned_words: Vec<String>,
    pub allowed_words: Vec<String>,
    pub blocked_users: Vec<String>,
    pub allowed_users: Vec<String>,
    pub special_users: Vec<String>,
    pub moderator_bypass: bool,
    pub block_other_alphabets: bool,
    pub spam_protection: bool,
    pub charge_points: u64,
    pub chat_template: String,
    pub gift_template: String,
    pub follow_template: String,
    pub join_template: String,
    pub subscribe_template: String,
    pub join_enabled: bool,
    pub min_gift_coins: u64,
    pub queue_limit: usize,
    /// Suara browser per penonton: uniqueId ke nama voice.
    pub viewer_voices: BTreeMap<String, String>,
    /// Kelompok yang dibaca: follower, subscriber, moderator, topGifter.
    /// Kosong berarti semua; lebih dari satu berarti cukup cocok salah satu.
    pub groups: Vec<String>,
    /// all membaca chat biasa, dot hanya chat berawalan titik, slash hanya
    /// chat berawalan garis miring. Awalan titik atau garis miring dibuang.
    pub command_type: String,
    /// Tolak spam huruf khusus sederhana: satu karakter berulang enam kali
    /// atau lebih, atau simbol lebih dari separuh pesan panjang.
    pub special_letter_spam_protection: bool,
}
impl Default for TtsConfig {
    fn default() -> Self {
        Self {
            voice: String::new(),
            rate: 1.0,
            pitch: 1.0,
            volume: 1.0,
            max_length: 180,
            cooldown_ms: 1500,
            banned_words: Vec::new(),
            allowed_words: Vec::new(),
            blocked_users: Vec::new(),
            allowed_users: Vec::new(),
            special_users: Vec::new(),
            moderator_bypass: true,
            block_other_alphabets: false,
            spam_protection: true,
            charge_points: 0,
            chat_template: "{text}".into(),
            gift_template: "{user} mengirim {gift} {count} kali".into(),
            follow_template: "{user} baru follow".into(),
            join_template: "{user} bergabung".into(),
            subscribe_template: "{user} baru subscribe".into(),
            join_enabled: false,
            min_gift_coins: 0,
            queue_limit: 20,
            viewer_voices: BTreeMap::new(),
            groups: Vec::new(),
            command_type: "all".into(),
            special_letter_spam_protection: false,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct OverlayConfig {
    pub chat_font_size: u64,
    pub chat_spacing: u64,
    pub chat_hide_after_sec: u64,
    pub chat_mini: bool,
    pub chat_show_avatar: bool,
    pub chat_random_colors: bool,
    pub chat_rtl: bool,
    pub chat_slide: bool,
    pub banner_text: String,
    pub frame_title: String,
    pub frame_color: String,
    pub last_x_type: String,
    pub last_x_count: u64,
    pub counter_kinds: Vec<String>,
}
impl Default for OverlayConfig {
    fn default() -> Self {
        Self {
            chat_font_size: 18,
            chat_spacing: 8,
            chat_hide_after_sec: 0,
            chat_mini: false,
            chat_show_avatar: true,
            chat_random_colors: true,
            chat_rtl: false,
            chat_slide: true,
            banner_text: "Selamat datang di live".into(),
            frame_title: "UnicTocLite".into(),
            frame_color: "#22c55e".into(),
            last_x_type: "gift".into(),
            last_x_count: 5,
            counter_kinds: ["viewers", "likes", "gifts", "coins", "follows"]
                .iter()
                .map(|s| s.to_string())
                .collect(),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct PointsConfig {
    pub chat: u64,
    pub like: u64,
    pub gift_per_coin: u64,
    pub follow: u64,
    pub share: u64,
    pub join: u64,
    pub subscribe: u64,
    pub points_per_level: u64,
    pub currency_name: String,
    /// Per menit untuk penonton sesi yang aktif lima menit terakhir. 0 berarti mati.
    pub per_minute: u64,
    pub subscriber_bonus_percent: u64,
    pub wheel_cost: u64,
    pub song_cost: u64,
}
impl Default for PointsConfig {
    fn default() -> Self {
        Self {
            chat: 5, like: 1, gift_per_coin: 10, follow: 50, share: 25, join: 10,
            subscribe: 500, points_per_level: 1000, currency_name: "poin".into(),
            per_minute: 0, subscriber_bonus_percent: 0, wheel_cost: 0, song_cost: 0,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SubathonConfig {
    pub initial_sec: i64,
    pub per_coin_sec: i64,
    pub follow_sec: i64,
    pub share_sec: i64,
    /// Per event like (TikTok mengirim like dalam batch), bukan per satu like.
    pub like_sec: i64,
    pub chat_sec: i64,
    pub subscribe_sec: i64,
    pub boost_percent: i64,
    pub random_sec: i64,
    pub random_min_sec: i64,
    /// Detik khusus per nama gift, menggantikan hitungan per coin. Boleh negatif.
    pub gift_seconds: BTreeMap<String, i64>,
}
impl Default for SubathonConfig {
    fn default() -> Self {
        Self {
            initial_sec: 3600,
            per_coin_sec: 5,
            follow_sec: 60,
            share_sec: 30,
            like_sec: 1,
            chat_sec: 5,
            subscribe_sec: 300,
            boost_percent: 0,
            random_sec: 0,
            random_min_sec: 0,
            gift_seconds: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ChallengeConfig {
    pub title: String,
    pub target: u64,
    pub event_kind: String,
    /// Tahap hadiah urut target. Tiap tahap yang terlewati sekali
    /// menjalankan preset aksi dan atau aksi inline-nya.
    pub stages: Vec<ChallengeStage>,
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct ChallengeStage {
    pub target: u64,
    pub title: String,
    pub reward: String,
    pub action_id: String,
    pub actions: Vec<RuleAction>,
}
impl Default for ChallengeConfig {
    fn default() -> Self {
        Self { title: "Challenge".into(), target: 100, event_kind: "gift".into(), stages: Vec::new() }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct LikeathonConfig {
    pub target: u64,
    pub duration_sec: u64,
    pub decay_percent: u64,
    pub decay_sec: u64,
}
impl Default for LikeathonConfig {
    fn default() -> Self {
        Self { target: 10_000, duration_sec: 1800, decay_percent: 10, decay_sec: 10 }
    }
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct GiftCounterConfig {
    pub gift_name: String,
    pub title: String,
    pub target: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct CoinJarConfig {
    pub enabled: bool,
    pub min_coins: u64,
    pub gifts: Vec<String>,
    pub target: u64,
}
impl Default for CoinJarConfig {
    fn default() -> Self {
        Self { enabled: true, min_coins: 0, gifts: Vec::new(), target: 1000 }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct GiftBattleConfig {
    pub gift_a: String,
    pub gift_b: String,
    pub label_a: String,
    pub label_b: String,
    pub target: u64,
    /// coins atau count.
    pub score_by: String,
}
impl Default for GiftBattleConfig {
    fn default() -> Self {
        Self {
            gift_a: "Rose".into(), gift_b: "GG".into(),
            label_a: "Tim Rose".into(), label_b: "Tim GG".into(),
            target: 500, score_by: "coins".into(),
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct CountdownConfig {
    pub label: String,
    pub duration_sec: u64,
}
impl Default for CountdownConfig {
    fn default() -> Self {
        Self { label: "Mulai sebentar lagi".into(), duration_sec: 600 }
    }
}

const RULE_TRIGGERS: &[&str] = &[
    "gift", "like", "follow", "share", "chat", "member", "subscribe", "command", "goal", "timer",
];
const ACTION_KINDS: &[&str] = &[
    "alert", "sound", "tts", "goal", "points", "webhook", "obsScene", "obsSource", "keystroke",
    "wheel", "subathon", "challenge", "likeathon", "streamerbot", "voicemod", "reply", "media",
    "countdown", "minecraft",
];

/// Bundel aksi yang dapat dipakai ulang banyak rule lewat actionIds.
#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct ActionPreset {
    pub id: String,
    pub name: String,
    pub actions: Vec<RuleAction>,
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct RuleAction {
    pub kind: String,
    pub value: String,
    pub amount: i64,
    pub target: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Rule {
    pub id: String,
    pub name: String,
    pub enabled: bool,
    pub trigger: String,
    pub gift_name: String,
    pub keyword: String,
    pub min_coins: u64,
    pub min_count: u64,
    /// Ambang kumulatif sesi untuk trigger ini, mis. total likes.
    pub min_total: u64,
    pub cooldown_global_sec: u64,
    pub cooldown_user_sec: u64,
    /// all, follower, subscriber, moderator, topGifter, atau specific.
    pub actor: String,
    pub actor_user: String,
    pub first_activity: bool,
    pub priority: i64,
    /// Pilih satu grup aksi secara acak (aksi inline atau satu preset).
    pub random_action: bool,
    pub stop_after: bool,
    pub screen: String,
    pub duration_ms: u64,
    pub fade_ms: u64,
    pub volume: f64,
    pub auto_off: bool,
    pub action_ids: Vec<String>,
    pub actions: Vec<RuleAction>,
}
impl Default for Rule {
    fn default() -> Self {
        Self {
            id: String::new(),
            name: String::new(),
            enabled: true,
            trigger: "gift".into(),
            gift_name: String::new(),
            keyword: String::new(),
            min_coins: 0,
            min_count: 0,
            min_total: 0,
            cooldown_global_sec: 0,
            cooldown_user_sec: 0,
            actor: "all".into(),
            actor_user: String::new(),
            first_activity: false,
            priority: 0,
            random_action: false,
            stop_after: false,
            screen: "default".into(),
            duration_ms: 4000,
            fade_ms: 300,
            volume: 1.0,
            auto_off: false,
            action_ids: Vec::new(),
            actions: Vec::new(),
        }
    }
}


#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct WheelSegment {
    pub text: String,
    pub color: String,
    pub action_id: String,
    pub actions: Vec<RuleAction>,
}

/// Satu Wheel of Actions. Roda lama wheelItems tetap terpisah dan tetap jalan.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct WheelConfig {
    pub id: String,
    pub name: String,
    pub enabled: bool,
    /// gift, like, follow, share, chat, member, subscribe, atau command.
    pub trigger: String,
    pub gift_name: String,
    pub keyword: String,
    pub segments: Vec<WheelSegment>,
}
impl Default for WheelConfig {
    fn default() -> Self {
        Self {
            id: String::new(), name: String::new(), enabled: true,
            trigger: "gift".into(), gift_name: String::new(),
            keyword: String::new(), segments: Vec::new(),
        }
    }
}

/// Preset timer bernama. kind subathon boleh membawa salinan pengaturan
/// subathon utuh; kind countdown memakai seconds dan label.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct TimerPreset {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub seconds: i64,
    pub label: String,
    pub subathon: Option<SubathonConfig>,
}
impl Default for TimerPreset {
    fn default() -> Self {
        Self {
            id: String::new(), name: String::new(), kind: "subathon".into(),
            seconds: 0, label: String::new(), subathon: None,
        }
    }
}

/// Grup gift untuk timer: gift di grup menambah subathonSec per gift,
/// kalah dari giftSeconds persis dan menang dari hitungan per coin.
#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct GiftGroup {
    pub id: String,
    pub name: String,
    pub gifts: Vec<String>,
    pub subathon_sec: i64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Config {
    pub username: String,
    pub goals: Goals,
    pub commands: Vec<Command>,
    pub gift_triggers: Vec<GiftTrigger>,
    pub alerts: Alerts,
    pub tts: TtsConfig,
    pub overlay: OverlayConfig,
    pub points: PointsConfig,
    pub wheel_items: Vec<String>,
    pub subathon: SubathonConfig,
    pub challenge: ChallengeConfig,
    pub likeathon: LikeathonConfig,
    pub countdown: CountdownConfig,
    pub rules: Vec<Rule>,
    pub actions: Vec<ActionPreset>,
    pub alerts_enabled: bool,
    pub screens: Vec<String>,
    pub gift_counters: Vec<GiftCounterConfig>,
    pub coin_jar: CoinJarConfig,
    pub gift_battle: GiftBattleConfig,
    /// Satu custom goal tercapai mereset ketiga custom goal.
    pub poll_mode: bool,
    /// Webhook Event API umum: tiap event dikirim ke semua URL ini.
    pub webhooks: Vec<String>,
    pub wheels: Vec<WheelConfig>,
    pub timer_presets: Vec<TimerPreset>,
    pub gift_groups: Vec<GiftGroup>,
}
impl Default for Config {
    fn default() -> Self {
        let cmd = |t: &str, r: &str| Command { trigger: t.into(), response: r.into(), ..Command::default() };
        Self {
            username: String::new(),
            goals: Goals::default(),
            commands: vec![
                cmd("!social", "Follow akun gue ya, link ada di bio!"),
                cmd("!discord", "Join Discord komunitas, link ada di bio!"),
                cmd("!donasi", "Dukung stream ini, link donasi ada di bio!"),
            ],
            gift_triggers: vec![
                GiftTrigger { gift_name: "Rose".into(), sound: "coin".into() },
                GiftTrigger { gift_name: "GG".into(), sound: "fanfare".into() },
            ],
            alerts: Alerts::default(),
            tts: TtsConfig::default(),
            overlay: OverlayConfig::default(),
            points: PointsConfig::default(),
            wheel_items: ["Zonk", "Mabar bareng", "Push rank", "Ganti hero", "Nyanyi", "Giveaway kecil"]
                .iter()
                .map(|s| s.to_string())
                .collect(),
            subathon: SubathonConfig::default(),
            challenge: ChallengeConfig::default(),
            likeathon: LikeathonConfig::default(),
            countdown: CountdownConfig::default(),
            rules: Vec::new(),
            actions: Vec::new(),
            alerts_enabled: true,
            screens: vec!["default".into()],
            gift_counters: Vec::new(),
            coin_jar: CoinJarConfig::default(),
            gift_battle: GiftBattleConfig::default(),
            poll_mode: false,
            webhooks: Vec::new(),
            wheels: Vec::new(),
            timer_presets: Vec::new(),
            gift_groups: Vec::new(),
        }
    }
}

fn valid_sound_ref(sound: &str) -> bool {
    matches!(sound, "beep" | "pop" | "coin" | "fanfare") || safe_sound_name(sound).is_some()
}

fn valid_keys(value: &str) -> bool {
    let keys: Vec<&str> = value.split(',').map(str::trim).filter(|k| !k.is_empty()).collect();
    !keys.is_empty() && keys.len() <= 16 && keys.iter().all(|k| integrations::valid_key(k))
}

fn sanitize_actions(actions: &mut Vec<RuleAction>) {
    actions.truncate(20);
    actions.retain(|a| {
        if !ACTION_KINDS.contains(&a.kind.as_str()) {
            return false;
        }
        match a.kind.as_str() {
            // URL, tombol, dan media tidak valid dibuang, bukan disimpan lalu gagal diam diam.
            "webhook" => valid_http_url(if a.target.is_empty() { &a.value } else { &a.target }),
            "keystroke" => valid_keys(&a.value),
            "sound" => a.value.is_empty() || valid_sound_ref(&a.value),
            "media" => safe_media_name(&a.value).is_some(),
            // Perintah Minecraft dari config pemilik: satu baris ASCII,
            // tanpa teks penonton. Placeholder penonton disanitasi saat jalan.
            "minecraft" => integrations::validate_rcon_command(&a.value).is_ok()
                && !a.value.contains("{text}") && !a.value.contains("{comment}")
                && !a.value.contains("{args}"),
            _ => true,
        }
    });
    for a in actions {
        a.value = truncate_text(&a.value, 500);
        a.target = truncate_text(&a.target, 500);
        a.amount = a.amount.clamp(-1_000_000, 1_000_000);
        if a.kind == "keystroke" {
            // amount aksi keystroke adalah jeda antar tombol dalam milidetik.
            a.amount = a.amount.clamp(0, 5000);
        }
    }
}

fn sanitize_subathon(sub: &mut SubathonConfig) {
    sub.initial_sec = sub.initial_sec.clamp(0, 604_800);
    for v in [&mut sub.per_coin_sec, &mut sub.follow_sec, &mut sub.share_sec, &mut sub.like_sec, &mut sub.chat_sec, &mut sub.subscribe_sec] {
        *v = (*v).clamp(-86_400, 86_400);
    }
    sub.boost_percent = sub.boost_percent.clamp(0, 1000);
    sub.random_sec = sub.random_sec.clamp(-86_400, 86_400);
    sub.random_min_sec = sub.random_min_sec.clamp(-86_400, 86_400);
    if sub.random_min_sec > sub.random_sec { std::mem::swap(&mut sub.random_min_sec, &mut sub.random_sec); }
    sub.gift_seconds = std::mem::take(&mut sub.gift_seconds)
        .into_iter().take(100)
        .map(|(k, v)| (truncate_text(k.trim(), 80), v.clamp(-86_400, 86_400)))
        .filter(|(k, _)| !k.is_empty()).collect();
}

fn valid_color(color: &str) -> bool {
    color.len() == 7 && color.starts_with('#')
        && color[1..].chars().all(|c| c.is_ascii_hexdigit())
}

impl Config {
    // Batas wajar di perbatasan input: config lama tetap terbaca karena
    // semua field baru punya default, yang di luar batas di-clamp atau dibuang.
    fn sanitized(mut self) -> Self {
        for name in GOAL_NAMES {
            if let Some(g) = self.goals.get_mut(name) {
                g.target = g.target.clamp(1, 1_000_000_000);
                g.value = g.value.clamp(0, 1_000_000_000);
                g.title = truncate_text(g.title.trim(), 80);
                if g.title.is_empty() {
                    g.title = goal_default_title(name).into();
                }
                if !matches!(g.on_complete.as_str(), "keep" | "increase" | "double" | "hide") {
                    g.on_complete = "keep".into();
                }
                g.style = truncate_text(g.style.trim(), 32);
                if g.style.is_empty() {
                    g.style = "default".into();
                }
                g.poll_options = clean_list(std::mem::take(&mut g.poll_options), 8, 60);
                g.poll_votes.resize(g.poll_options.len(), 0);
                for v in &mut g.poll_votes {
                    *v = (*v).min(1_000_000_000);
                }
            }
        }
        self.commands.retain(|c| !c.trigger.trim().is_empty());
        self.commands.truncate(100);
        for c in &mut self.commands {
            c.trigger = truncate_text(c.trigger.trim(), 32);
            c.response = truncate_text(&c.response, 500);
            c.cooldown_sec = c.cooldown_sec.min(3600);
            c.cost = c.cost.min(1_000_000);
        }
        self.gift_triggers.retain(|t| !t.gift_name.trim().is_empty());
        self.gift_triggers.truncate(100);
        for t in &mut self.gift_triggers {
            t.gift_name = truncate_text(t.gift_name.trim(), 80);
            if !valid_sound_ref(&t.sound) {
                t.sound = "coin".into();
            }
        }
        let tts = &mut self.tts;
        tts.voice = truncate_text(tts.voice.trim(), 120);
        tts.rate = if tts.rate.is_finite() { tts.rate.clamp(0.5, 2.0) } else { 1.0 };
        tts.pitch = if tts.pitch.is_finite() { tts.pitch.clamp(0.0, 2.0) } else { 1.0 };
        tts.volume = if tts.volume.is_finite() { tts.volume.clamp(0.0, 1.0) } else { 1.0 };
        tts.max_length = tts.max_length.clamp(10, 500);
        tts.cooldown_ms = tts.cooldown_ms.min(60_000);
        tts.charge_points = tts.charge_points.min(100_000);
        tts.banned_words = clean_list(std::mem::take(&mut tts.banned_words), 200, 80);
        tts.allowed_words = clean_list(std::mem::take(&mut tts.allowed_words), 200, 80);
        tts.blocked_users = clean_list(std::mem::take(&mut tts.blocked_users), 200, 64);
        tts.allowed_users = clean_list(std::mem::take(&mut tts.allowed_users), 200, 64);
        tts.special_users = clean_list(std::mem::take(&mut tts.special_users), 200, 64);
        for t in [&mut tts.chat_template, &mut tts.gift_template, &mut tts.follow_template, &mut tts.join_template, &mut tts.subscribe_template] {
            *t = truncate_text(t, 300);
        }
        if tts.chat_template.is_empty() { tts.chat_template = "{text}".into(); }
        tts.min_gift_coins = tts.min_gift_coins.min(1_000_000_000);
        tts.queue_limit = tts.queue_limit.clamp(1, 200);
        tts.viewer_voices = std::mem::take(&mut tts.viewer_voices)
            .into_iter().take(200)
            .map(|(k, v)| (truncate_text(k.trim(), 64), truncate_text(v.trim(), 120)))
            .filter(|(k, v)| !k.is_empty() && !v.is_empty()).collect();
        tts.groups = clean_list(std::mem::take(&mut tts.groups), 4, 32)
            .into_iter()
            .filter(|g| matches!(g.as_str(), "follower" | "subscriber" | "moderator" | "topGifter"))
            .collect();
        if !matches!(tts.command_type.as_str(), "all" | "dot" | "slash") {
            tts.command_type = "all".into();
        }

        let o = &mut self.overlay;
        o.chat_font_size = o.chat_font_size.clamp(10, 64);
        o.chat_spacing = o.chat_spacing.min(64);
        o.chat_hide_after_sec = o.chat_hide_after_sec.min(3600);
        o.banner_text = truncate_text(&o.banner_text, 200);
        o.frame_title = truncate_text(&o.frame_title, 80);
        let color_ok = o.frame_color.len() == 7
            && o.frame_color.starts_with('#')
            && o.frame_color[1..].chars().all(|c| c.is_ascii_hexdigit());
        if !color_ok {
            o.frame_color = "#22c55e".into();
        }
        if !EVENT_KINDS.contains(&o.last_x_type.as_str()) {
            o.last_x_type = "gift".into();
        }
        o.last_x_count = o.last_x_count.clamp(1, 20);
        o.counter_kinds = clean_list(std::mem::take(&mut o.counter_kinds), 12, 32)
            .into_iter()
            .filter(|k| {
                matches!(
                    k.as_str(),
                    "viewers" | "likes" | "gifts" | "coins" | "follows" | "shares" | "members"
                        | "chats" | "subs" | "pointsEarned" | "peakViewers"
                )
            })
            .collect();
        if o.counter_kinds.is_empty() {
            o.counter_kinds = OverlayConfig::default().counter_kinds;
        }

        let p = &mut self.points;
        for v in [&mut p.chat, &mut p.like, &mut p.gift_per_coin, &mut p.follow, &mut p.share, &mut p.join, &mut p.subscribe] {
            *v = (*v).min(100_000);
        }
        p.points_per_level = p.points_per_level.clamp(1, 10_000_000);
        p.currency_name = truncate_text(p.currency_name.trim(), 32);
        if p.currency_name.is_empty() { p.currency_name = "poin".into(); }
        p.per_minute = p.per_minute.min(100_000);
        p.subscriber_bonus_percent = p.subscriber_bonus_percent.min(1000);
        p.wheel_cost = p.wheel_cost.min(1_000_000);
        p.song_cost = p.song_cost.min(1_000_000);

        self.wheel_items = clean_list(std::mem::take(&mut self.wheel_items), 24, 80);
        if self.wheel_items.is_empty() {
            self.wheel_items = Config::default().wheel_items;
        }
        sanitize_subathon(&mut self.subathon);
        self.challenge.title = truncate_text(self.challenge.title.trim(), 80);
        if self.challenge.title.is_empty() {
            self.challenge.title = "Challenge".into();
        }
        self.challenge.target = self.challenge.target.clamp(1, 1_000_000_000);
        if !EVENT_KINDS.contains(&self.challenge.event_kind.as_str()) && self.challenge.event_kind != "coins" {
            self.challenge.event_kind = "gift".into();
        }
        self.challenge.stages.truncate(20);
        for stage in &mut self.challenge.stages {
            stage.target = stage.target.clamp(1, 1_000_000_000);
            stage.title = truncate_text(stage.title.trim(), 80);
            stage.reward = truncate_text(stage.reward.trim(), 200);
            stage.action_id = truncate_text(stage.action_id.trim(), 64);
            sanitize_actions(&mut stage.actions);
        }
        self.challenge.stages.sort_by_key(|stage| stage.target);
        for (i, stage) in self.challenge.stages.iter_mut().enumerate() {
            if stage.title.is_empty() { stage.title = format!("Tahap {}", i + 1); }
        }
        self.likeathon.target = self.likeathon.target.clamp(1, 1_000_000_000);
        self.likeathon.duration_sec = self.likeathon.duration_sec.min(604_800);
        self.likeathon.decay_percent = self.likeathon.decay_percent.min(100);
        self.likeathon.decay_sec = self.likeathon.decay_sec.clamp(1, 3600);
        self.screens = clean_list(std::mem::take(&mut self.screens), 16, 32)
            .into_iter()
            .filter(|x| x.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-')))
            .collect();
        if self.screens.is_empty() { self.screens = vec!["default".into()]; }
        self.gift_counters.retain(|g| !g.gift_name.trim().is_empty());
        self.gift_counters.truncate(12);
        for g in &mut self.gift_counters {
            g.gift_name = truncate_text(g.gift_name.trim(), 80);
            g.title = truncate_text(g.title.trim(), 80);
            if g.title.is_empty() { g.title = g.gift_name.clone(); }
            g.target = g.target.clamp(1, 1_000_000_000);
        }
        self.coin_jar.min_coins = self.coin_jar.min_coins.min(1_000_000_000);
        self.coin_jar.target = self.coin_jar.target.clamp(1, 1_000_000_000);
        self.coin_jar.gifts = clean_list(std::mem::take(&mut self.coin_jar.gifts), 50, 80);
        let b = &mut self.gift_battle;
        b.gift_a = truncate_text(b.gift_a.trim(), 80);
        b.gift_b = truncate_text(b.gift_b.trim(), 80);
        b.label_a = truncate_text(b.label_a.trim(), 80);
        b.label_b = truncate_text(b.label_b.trim(), 80);
        b.target = b.target.clamp(1, 1_000_000_000);
        if !matches!(b.score_by.as_str(), "coins" | "count") { b.score_by = "coins".into(); }
        self.countdown.label = truncate_text(&self.countdown.label, 80);
        self.countdown.duration_sec = self.countdown.duration_sec.min(604_800);

        self.rules.truncate(100);
        for (i, rule) in self.rules.iter_mut().enumerate() {
            rule.id = truncate_text(rule.id.trim(), 64);
            if rule.id.is_empty() {
                rule.id = format!("rule-{}", i + 1);
            }
            rule.name = truncate_text(rule.name.trim(), 80);
            if !RULE_TRIGGERS.contains(&rule.trigger.as_str()) {
                rule.trigger = "gift".into();
            }
            rule.gift_name = truncate_text(rule.gift_name.trim(), 80);
            rule.keyword = truncate_text(rule.keyword.trim(), 120);
            rule.min_coins = rule.min_coins.min(1_000_000_000);
            rule.min_count = rule.min_count.min(1_000_000_000);
            rule.min_total = rule.min_total.min(1_000_000_000);
            rule.cooldown_global_sec = rule.cooldown_global_sec.min(86_400);
            rule.cooldown_user_sec = rule.cooldown_user_sec.min(86_400);
            if !matches!(rule.actor.as_str(), "all" | "follower" | "subscriber" | "moderator" | "topGifter" | "specific") {
                rule.actor = "all".into();
            }
            rule.actor_user = truncate_text(rule.actor_user.trim(), 64);
            rule.priority = rule.priority.clamp(-1000, 1000);
            rule.screen = truncate_text(rule.screen.trim(), 32);
            if rule.screen.is_empty() { rule.screen = "default".into(); }
            rule.duration_ms = rule.duration_ms.min(120_000);
            rule.fade_ms = rule.fade_ms.min(10_000);
            rule.volume = if rule.volume.is_finite() { rule.volume.clamp(0.0, 1.0) } else { 1.0 };
            rule.action_ids = clean_list(std::mem::take(&mut rule.action_ids), 20, 64);
            sanitize_actions(&mut rule.actions);
        }
        self.actions.truncate(100);
        for (i, preset) in self.actions.iter_mut().enumerate() {
            preset.id = truncate_text(preset.id.trim(), 64);
            if preset.id.is_empty() { preset.id = format!("action-{}", i + 1); }
            preset.name = truncate_text(preset.name.trim(), 80);
            sanitize_actions(&mut preset.actions);
        }
        self.wheels.truncate(20);
        let palette = ["#22c55e", "#eab308", "#38bdf8", "#f472b6", "#a78bfa", "#fb923c"];
        let mut wheel_ids: HashSet<String> = HashSet::new();
        for (i, wheel) in self.wheels.iter_mut().enumerate() {
            wheel.id = truncate_text(wheel.id.trim(), 64);
            if wheel.id.is_empty() { wheel.id = format!("wheel-{}", i + 1); }
            wheel.name = truncate_text(wheel.name.trim(), 80);
            if wheel.name.is_empty() { wheel.name = wheel.id.clone(); }
            if !matches!(wheel.trigger.as_str(),
                "gift" | "like" | "follow" | "share" | "chat" | "member" | "subscribe" | "command") {
                wheel.trigger = "gift".into();
            }
            wheel.gift_name = truncate_text(wheel.gift_name.trim(), 80);
            wheel.keyword = truncate_text(wheel.keyword.trim(), 120);
            wheel.segments.retain(|seg| !seg.text.trim().is_empty());
            wheel.segments.truncate(24);
            for (j, seg) in wheel.segments.iter_mut().enumerate() {
                seg.text = truncate_text(seg.text.trim(), 80);
                if !valid_color(&seg.color) { seg.color = palette[j % palette.len()].into(); }
                seg.action_id = truncate_text(seg.action_id.trim(), 64);
                sanitize_actions(&mut seg.actions);
            }
        }
        // Id ganda: yang pertama menang, roda tanpa segmen tidak bisa diputar.
        self.wheels.retain(|w| !w.segments.is_empty() && wheel_ids.insert(w.id.clone()));
        self.timer_presets.truncate(20);
        let mut preset_ids: HashSet<String> = HashSet::new();
        for (i, preset) in self.timer_presets.iter_mut().enumerate() {
            preset.id = truncate_text(preset.id.trim(), 64);
            if preset.id.is_empty() { preset.id = format!("timer-{}", i + 1); }
            preset.name = truncate_text(preset.name.trim(), 80);
            if preset.name.is_empty() { preset.name = preset.id.clone(); }
            if !matches!(preset.kind.as_str(), "subathon" | "countdown") {
                preset.kind = "subathon".into();
            }
            preset.seconds = preset.seconds.clamp(0, 604_800);
            preset.label = truncate_text(preset.label.trim(), 80);
            if let Some(sub) = &mut preset.subathon { sanitize_subathon(sub); }
            if preset.kind == "countdown" { preset.subathon = None; }
        }
        self.timer_presets.retain(|p| preset_ids.insert(p.id.clone()));
        self.gift_groups.truncate(20);
        for (i, group) in self.gift_groups.iter_mut().enumerate() {
            group.id = truncate_text(group.id.trim(), 64);
            if group.id.is_empty() { group.id = format!("grup-{}", i + 1); }
            group.name = truncate_text(group.name.trim(), 80);
            if group.name.is_empty() { group.name = group.id.clone(); }
            group.gifts = clean_list(std::mem::take(&mut group.gifts), 50, 80);
            group.subathon_sec = group.subathon_sec.clamp(-86_400, 86_400);
        }
        self.gift_groups.retain(|g| !g.gifts.is_empty());
        self.webhooks = clean_list(std::mem::take(&mut self.webhooks), 20, 2048)
            .into_iter()
            .filter(|u| valid_http_url(u))
            .collect();
        self.username = clean_username(&self.username);
        self
    }
}

pub fn clean_username(raw: &str) -> String {
    raw.trim().trim_start_matches('@').to_string()
}

fn valid_username(u: &str) -> bool {
    !u.is_empty()
        && u.len() <= 64
        && u.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

// ---------- Event, data persisten, games ----------

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct User {
    pub unique_id: String,
    pub nickname: String,
    pub avatar: String,
    pub moderator: bool,
    pub subscriber: bool,
    pub follower: bool,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Event {
    pub id: u64,
    pub time: u64,
    #[serde(rename = "type")]
    pub kind: String,
    pub user: Option<User>,
    pub text: String,
    pub gift_name: String,
    pub coins: u64,
    pub count: u64,
    pub total: Option<u64>,
}

#[derive(Default)]
pub struct EventInput {
    pub kind: &'static str,
    pub user: Option<User>,
    pub text: String,
    pub gift_name: String,
    pub coins: u64,
    pub count: u64,
    pub total: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct Counters {
    pub viewers: u64,
    pub likes: u64,
    pub gifts: u64,
    pub coins: u64,
    pub follows: u64,
    pub shares: u64,
    pub members: u64,
    pub chats: u64,
    pub subs: u64,
    pub points_earned: u64,
    pub peak_viewers: u64,
}

impl Counters {
    fn apply(&mut self, ev: &Event) {
        match ev.kind.as_str() {
            "chat" => self.chats += 1,
            "gift" => {
                let n = ev.count.max(1);
                self.gifts = self.gifts.saturating_add(n);
                self.coins = self.coins.saturating_add(ev.coins.saturating_mul(n));
            }
            "like" => match ev.total {
                // totalLikeCount dari TikTok otoritatif bila tersedia dan tidak mundur.
                Some(t) if t >= self.likes => self.likes = t,
                _ => self.likes = self.likes.saturating_add(ev.count.max(1)),
            },
            "follow" => self.follows += 1,
            "share" => self.shares += 1,
            "member" => self.members += 1,
            "subscribe" => self.subs += 1,
            "roomUser" => {
                if let Some(t) = ev.total {
                    self.viewers = t;
                    self.peak_viewers = self.peak_viewers.max(t);
                }
            }
            _ => {}
        }
    }
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct Viewer {
    pub unique_id: String,
    pub nickname: String,
    pub points: i64,
    pub level: u64,
    pub chats: u64,
    pub likes: u64,
    pub gifts: u64,
    pub coins: u64,
    pub follows: u64,
    pub shares: u64,
    pub joins: u64,
    pub subs: u64,
    pub first_seen: u64,
    pub last_seen: u64,
    pub moderator: bool,
    pub subscriber: bool,
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct Session {
    pub id: u64,
    pub username: String,
    pub started_at: u64,
    pub ended_at: Option<u64>,
    pub counters: Counters,
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct Reply {
    pub id: u64,
    pub time: u64,
    pub user: String,
    pub text: String,
    pub status: String,
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct TtsLog {
    pub time: u64,
    pub user: String,
    pub text: String,
    pub reason: String,
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct SongRequest {
    pub id: u64,
    pub time: u64,
    pub user: String,
    pub query: String,
    pub uri: String,
    pub title: String,
    pub artist: String,
    pub status: String,
}

#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct LedgerEntry {
    pub id: u64,
    pub time: u64,
    pub user: String,
    pub delta: i64,
    pub balance: i64,
    pub reason: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct PersistentData {
    pub viewers: BTreeMap<String, Viewer>,
    pub sessions: Vec<Session>,
    pub replies: Vec<Reply>,
    pub tts_log: Vec<TtsLog>,
    pub song_queue: Vec<SongRequest>,
    pub ledger: Vec<LedgerEntry>,
    pub profiles: BTreeMap<String, Config>,
    pub active_profile: String,
    pub undo_config: Option<Config>,
    pub next_id: u64,
}
impl Default for PersistentData {
    fn default() -> Self {
        Self {
            viewers: BTreeMap::new(),
            sessions: Vec::new(),
            replies: Vec::new(),
            tts_log: Vec::new(),
            song_queue: Vec::new(),
            ledger: Vec::new(),
            profiles: BTreeMap::new(),
            active_profile: String::new(),
            undo_config: None,
            next_id: 1,
        }
    }
}

#[derive(Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct WheelState {
    pub items: Vec<String>,
    pub last_result: String,
    pub rotation: f64,
    pub spin_id: u64,
    pub spinning: bool,
    #[serde(skip)]
    pub spin_at: u64,
}

#[derive(Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct NamedWheelState {
    pub id: String,
    pub name: String,
    pub segments: Vec<WheelSegment>,
    pub last_result: String,
    pub last_index: Option<usize>,
    pub last_user: String,
    pub rotation: f64,
    pub spin_id: u64,
    pub spinning: bool,
    #[serde(skip)]
    pub spin_at: u64,
}

#[derive(Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SubathonState {
    pub active: bool,
    pub paused: bool,
    pub ends_at: Option<u64>,
    pub remaining_sec: i64,
    pub total_added_sec: i64,
}

#[derive(Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ChallengeState {
    pub active: bool,
    pub title: String,
    pub current: i64,
    pub target: u64,
    pub event_kind: String,
    /// Tahap berikut yang belum tercapai, sama dengan jumlah tahap selesai.
    pub stage_index: usize,
    pub completed_stages: Vec<String>,
    pub last_reward: String,
}

#[derive(Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct LikeathonState {
    pub active: bool,
    pub current: u64,
    pub target: u64,
    pub ends_at: Option<u64>,
    pub ranking: Vec<LikeScore>,
    #[serde(skip)]
    pub last_decay_at: u64,
}

#[derive(Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct LikeScore {
    pub unique_id: String,
    pub nickname: String,
    pub score: f64,
    pub likes: u64,
}

#[derive(Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct CoinJarState {
    pub total_coins: u64,
    pub count: u64,
    pub last_gift: String,
    pub last_user: String,
}

#[derive(Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Bid {
    pub unique_id: String,
    pub nickname: String,
    pub coins: u64,
}

#[derive(Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct CoinMatchState {
    pub active: bool,
    pub ends_at: Option<u64>,
    pub leader: String,
    pub bids: Vec<Bid>,
    pub total_coins: u64,
}

#[derive(Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct GiftBattleState {
    pub active: bool,
    pub score_a: u64,
    pub score_b: u64,
    pub winner: String,
}

#[derive(Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Games {
    pub wheel: WheelState,
    pub subathon: SubathonState,
    pub challenge: ChallengeState,
    pub likeathon: LikeathonState,
    pub coin_jar: CoinJarState,
    pub coin_match: CoinMatchState,
    pub gift_battle: GiftBattleState,
    pub wheels: Vec<NamedWheelState>,
}

#[derive(Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct CountdownState {
    pub active: bool,
    pub paused: bool,
    pub label: String,
    pub ends_at: Option<u64>,
    pub remaining_sec: i64,
}

#[derive(Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct SessionViewer {
    pub unique_id: String,
    pub nickname: String,
    pub coins: u64,
    pub gifts: u64,
    pub likes: u64,
    pub chats: u64,
    pub last_like_at: u64,
    pub last_gift_at: u64,
}

#[derive(Clone, Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct GiftFeedItem {
    pub id: u64,
    pub time: u64,
    pub user: String,
    pub nickname: String,
    pub gift_name: String,
    pub coins: u64,
    pub count: u64,
    pub total_coins: u64,
    pub streak: u64,
}

struct Inner {
    status: String,
    status_message: String,
    username: String,
    simulate: bool,
    started_at: Option<u64>,
    counters: Counters,
    events: Vec<Event>,
    next_id: u64,
    config: Config,
    data: PersistentData,
    games: Games,
    countdown: CountdownState,
    current_session_id: Option<u64>,
    cooldowns: HashMap<String, u64>,
    tts_last: HashMap<String, (u64, String)>,
    completed_goals: HashSet<String>,
    session_viewers: BTreeMap<String, SessionViewer>,
    session_seen: HashSet<String>,
    join_announced: HashSet<String>,
    gift_feed: Vec<GiftFeedItem>,
    gift_counter_values: BTreeMap<String, u64>,
    observed_gifts: BTreeMap<String, (u64, u64)>,
    last_liker: String,
    last_gifter: String,
    last_follower: String,
    rule_cooldowns: HashMap<String, u64>,
    tts_queue: Vec<u64>,
    timer_zero_pending: Vec<String>,
    wheel_depth: usize,
    last_minute_points: u64,
    data_dirty: bool,
    config_dirty: bool,
    last_data_save: u64,
    // Naik tiap connect/disconnect/simulator berubah; thread lama yang
    // generasinya tidak cocok diabaikan, jadi tidak ada event nyasar.
    generation: u64,
    sim_generation: u64,
}

impl Inner {
    fn new(config: Config, data: PersistentData) -> Self {
        let games = Games {
            wheel: WheelState { items: config.wheel_items.clone(), ..WheelState::default() },
            subathon: SubathonState::default(),
            challenge: ChallengeState {
                active: false,
                title: config.challenge.title.clone(),
                current: 0,
                target: config.challenge.target,
                event_kind: config.challenge.event_kind.clone(),
                ..ChallengeState::default()
            },
            likeathon: LikeathonState { target: config.likeathon.target, ..LikeathonState::default() },
            wheels: config.wheels.iter().map(|w| NamedWheelState {
                id: w.id.clone(), name: w.name.clone(), segments: w.segments.clone(),
                ..NamedWheelState::default()
            }).collect(),
            ..Games::default()
        };
        let countdown = CountdownState {
            label: config.countdown.label.clone(),
            remaining_sec: config.countdown.duration_sec as i64,
            ..CountdownState::default()
        };
        Self {
            status: "disconnected".into(),
            status_message: String::new(),
            username: config.username.clone(),
            simulate: false,
            started_at: None,
            counters: Counters::default(),
            events: Vec::new(),
            next_id: 1,
            config,
            data,
            games,
            countdown,
            current_session_id: None,
            cooldowns: HashMap::new(),
            tts_last: HashMap::new(),
            completed_goals: HashSet::new(),
            session_viewers: BTreeMap::new(),
            session_seen: HashSet::new(),
            join_announced: HashSet::new(),
            gift_feed: Vec::new(),
            gift_counter_values: BTreeMap::new(),
            observed_gifts: BTreeMap::new(),
            last_liker: String::new(),
            last_gifter: String::new(),
            last_follower: String::new(),
            rule_cooldowns: HashMap::new(),
            tts_queue: Vec::new(),
            timer_zero_pending: Vec::new(),
            wheel_depth: 0,
            last_minute_points: 0,
            data_dirty: false,
            config_dirty: false,
            last_data_save: 0,
            generation: 0,
            sim_generation: 0,
        }
    }

    fn next_data_id(&mut self) -> u64 {
        let id = self.data.next_id.max(1);
        self.data.next_id = id + 1;
        id
    }
}

// Aksi keluar proses (webhook, OBS, dan kawan kawan) dijalankan di thread
// sendiri sesudah event disiarkan, jadi integrasi lambat tidak menahan event.
enum ExternalTask {
    Webhook { url: String, payload: Value, effect: Value },
    ObsScene { name: String, effect: Value },
    ObsSource { scene: String, source: String, visible: bool, auto_off_ms: u64, effect: Value },
    Keystroke { keys: Vec<String>, delay_ms: u64, effect: Value },
    Minecraft { command: String, effect: Value },
    Streamerbot { name: String, args: Value, effect: Value },
    Voicemod { action: String, value: String, effect: Value },
    SpotifyRequest { id: u64, query: String },
}

fn level_for(points: i64, points_per_level: u64) -> u64 {
    1 + (points.max(0) as u64) / points_per_level.max(1)
}

fn viewer_key(unique_id: &str) -> String {
    unique_id.trim().trim_start_matches('@').to_ascii_lowercase()
}

fn event_total_coins(ev: &Event) -> u64 {
    if ev.kind == "gift" { ev.coins.saturating_mul(ev.count.max(1)) } else { 0 }
}

fn event_points(config: &PointsConfig, ev: &Event) -> u64 {
    match ev.kind.as_str() {
        "chat" => config.chat,
        "like" => config.like.saturating_mul(ev.count.max(1)),
        "gift" => config.gift_per_coin.saturating_mul(event_total_coins(ev)),
        "follow" => config.follow,
        "share" => config.share,
        "member" => config.join,
        "subscribe" => config.subscribe,
        _ => 0,
    }
}

fn update_viewer(s: &mut Inner, ev: &Event) -> u64 {
    let Some(user) = &ev.user else { return 0 };
    let key = viewer_key(&user.unique_id);
    if key.is_empty() {
        return 0;
    }
    let mut earned = event_points(&s.config.points, ev);
    if user.subscriber || ev.kind == "subscribe" {
        earned = earned.saturating_mul(100 + s.config.points.subscriber_bonus_percent) / 100;
    }
    let per_level = s.config.points.points_per_level;
    let viewer = s.data.viewers.entry(key).or_insert_with(|| Viewer {
        unique_id: user.unique_id.clone(),
        nickname: user.nickname.clone(),
        level: 1,
        first_seen: ev.time,
        ..Viewer::default()
    });
    if !user.nickname.is_empty() {
        viewer.nickname = user.nickname.clone();
    }
    viewer.last_seen = ev.time;
    viewer.moderator = viewer.moderator || user.moderator;
    viewer.subscriber = viewer.subscriber || user.subscriber || ev.kind == "subscribe";
    match ev.kind.as_str() {
        "chat" => viewer.chats += 1,
        "like" => viewer.likes = viewer.likes.saturating_add(ev.count.max(1)),
        "gift" => {
            viewer.gifts = viewer.gifts.saturating_add(ev.count.max(1));
            viewer.coins = viewer.coins.saturating_add(event_total_coins(ev));
        }
        "follow" => viewer.follows += 1,
        "share" => viewer.shares += 1,
        "member" => viewer.joins += 1,
        "subscribe" => viewer.subs += 1,
        _ => {}
    }
    viewer.points = viewer.points.saturating_add(earned as i64);
    viewer.level = level_for(viewer.points, per_level);
    let balance = viewer.points;
    s.data_dirty = true;
    if earned > 0 {
        record_ledger(s, &user.unique_id, earned as i64, balance, &ev.kind);
    }
    earned
}

fn record_ledger(s: &mut Inner, user: &str, delta: i64, balance: i64, reason: &str) {
    if delta == 0 { return; }
    let entry = LedgerEntry {
        id: s.next_data_id(), time: now_ms(), user: truncate_text(user, 64),
        delta, balance, reason: truncate_text(reason, 80),
    };
    push_capped(&mut s.data.ledger, entry, 1000);
    s.data_dirty = true;
}

/// Data sesi untuk gift feed, top gifters dan liker, last X, streak,
/// counter gift spesifik, dan katalog gift yang pernah terlihat.
fn update_session_data(s: &mut Inner, ev: &Event) {
    let Some(user) = &ev.user else { return };
    let key = viewer_key(&user.unique_id);
    if key.is_empty() { return; }
    let entry = s.session_viewers.entry(key.clone()).or_insert_with(|| SessionViewer {
        unique_id: user.unique_id.clone(), nickname: user.nickname.clone(), ..SessionViewer::default()
    });
    if !user.nickname.is_empty() { entry.nickname = user.nickname.clone(); }
    match ev.kind.as_str() {
        "chat" => entry.chats += 1,
        "like" => {
            entry.likes = entry.likes.saturating_add(ev.count.max(1));
            entry.last_like_at = ev.time;
            s.last_liker = user.unique_id.clone();
        }
        "follow" => s.last_follower = user.unique_id.clone(),
        "gift" => {
            let total = event_total_coins(ev);
            entry.gifts = entry.gifts.saturating_add(ev.count.max(1));
            entry.coins = entry.coins.saturating_add(total);
            entry.last_gift_at = ev.time;
            s.last_gifter = user.unique_id.clone();
            *s.gift_counter_values.entry(ev.gift_name.to_ascii_lowercase()).or_insert(0) += ev.count.max(1);
            let seen = s.observed_gifts.entry(ev.gift_name.clone()).or_insert((ev.coins, 0));
            seen.0 = ev.coins;
            seen.1 = seen.1.saturating_add(ev.count.max(1));
            // Streak orang dan gift yang sama dalam sepuluh detik jadi satu baris.
            if let Some(item) = s.gift_feed.iter_mut().rev().find(|x| {
                viewer_key(&x.user) == key
                    && x.gift_name.eq_ignore_ascii_case(&ev.gift_name)
                    && ev.time.saturating_sub(x.time) <= 10_000
            }) {
                item.time = ev.time;
                item.count = item.count.saturating_add(ev.count.max(1));
                item.streak = item.count;
                item.total_coins = item.total_coins.saturating_add(total);
            } else {
                push_capped(&mut s.gift_feed, GiftFeedItem {
                    id: ev.id, time: ev.time, user: user.unique_id.clone(),
                    nickname: user.nickname.clone(), gift_name: ev.gift_name.clone(),
                    coins: ev.coins, count: ev.count.max(1), total_coins: total,
                    streak: ev.count.max(1),
                }, 100);
            }
        }
        _ => {}
    }
}

fn viewer_of<'a>(s: &'a Inner, ev: &Event) -> Option<&'a Viewer> {
    ev.user.as_ref().and_then(|u| s.data.viewers.get(&viewer_key(&u.unique_id)))
}

fn add_points(s: &mut Inner, unique_id: &str, delta: i64) {
    add_points_reason(s, unique_id, delta, "penyesuaian");
}

fn add_points_reason(s: &mut Inner, unique_id: &str, delta: i64, reason: &str) {
    let per_level = s.config.points.points_per_level;
    let balance = match s.data.viewers.get_mut(&viewer_key(unique_id)) {
        Some(viewer) => {
            viewer.points = viewer.points.saturating_add(delta).clamp(-1_000_000_000, 1_000_000_000);
            viewer.level = level_for(viewer.points, per_level);
            viewer.points
        }
        None => return,
    };
    s.data_dirty = true;
    record_ledger(s, unique_id, delta, balance, reason);
}

fn push_capped<T>(items: &mut Vec<T>, item: T, max: usize) {
    items.push(item);
    if items.len() > max {
        let excess = items.len() - max;
        items.drain(..excess);
    }
}

fn add_reply(s: &mut Inner, user: &str, text: &str) {
    let reply = Reply {
        id: s.next_data_id(),
        time: now_ms(),
        user: truncate_text(user, 64),
        text: truncate_text(text, 500),
        // Read-only: balasan hanya antrean lokal, tidak dikirim ke TikTok.
        status: "local".into(),
    };
    push_capped(&mut s.data.replies, reply, 200);
    s.data_dirty = true;
}

fn start_session(s: &mut Inner, username: &str) {
    end_session(s);
    for name in GOAL_NAMES {
        if let Some(goal) = s.config.goals.get_mut(name) {
            if goal.reset_on_new_stream && name.starts_with("custom") {
                goal.value = 0;
                for v in &mut goal.poll_votes {
                    *v = 0;
                }
                s.config_dirty = true;
            }
        }
    }
    s.completed_goals.clear();
    s.session_viewers.clear();
    s.session_seen.clear();
    s.join_announced.clear();
    s.gift_feed.clear();
    s.gift_counter_values.clear();
    s.last_liker.clear();
    s.last_gifter.clear();
    s.last_follower.clear();
    s.games.likeathon.ranking.clear();
    s.games.likeathon.current = 0;
    let id = s.next_data_id();
    push_capped(
        &mut s.data.sessions,
        Session {
            id,
            username: truncate_text(username, 64),
            started_at: now_ms(),
            ended_at: None,
            counters: Counters::default(),
        },
        100,
    );
    s.current_session_id = Some(id);
    s.data_dirty = true;
}

fn end_session(s: &mut Inner) {
    if let Some(id) = s.current_session_id.take() {
        if let Some(session) = s.data.sessions.iter_mut().find(|x| x.id == id) {
            if session.ended_at.is_none() {
                session.ended_at = Some(now_ms());
            }
        }
        s.data_dirty = true;
    }
}

fn apply_to_session(s: &mut Inner, ev: &Event, points_earned: u64) {
    let Some(id) = s.current_session_id else { return };
    if let Some(session) = s.data.sessions.iter_mut().find(|x| x.id == id) {
        session.counters.apply(ev);
        session.counters.points_earned =
            session.counters.points_earned.saturating_add(points_earned);
        s.data_dirty = true;
    }
}

// ---------- Timer dan games ----------

fn remaining_sec(ends_at: Option<u64>, now: u64) -> i64 {
    ends_at.map(|e| (e.saturating_sub(now).saturating_add(999) / 1000) as i64).unwrap_or(0)
}

fn refresh_timers(s: &mut Inner, now: u64) {
    if s.games.wheel.spinning && now.saturating_sub(s.games.wheel.spin_at) > 4000 {
        s.games.wheel.spinning = false;
    }
    for wheel in &mut s.games.wheels {
        if wheel.spinning && now.saturating_sub(wheel.spin_at) > 4000 {
            wheel.spinning = false;
        }
    }
    if s.games.subathon.active && !s.games.subathon.paused {
        s.games.subathon.remaining_sec = remaining_sec(s.games.subathon.ends_at, now);
        if s.games.subathon.remaining_sec <= 0 {
            s.games.subathon.active = false;
            s.games.subathon.ends_at = None;
            s.games.subathon.remaining_sec = 0;
            s.timer_zero_pending.push("subathon".into());
        }
    }
    if s.games.likeathon.active {
        if let Some(ends) = s.games.likeathon.ends_at {
            if ends <= now {
                s.games.likeathon.active = false;
            }
        }
    }
    if s.countdown.active && !s.countdown.paused {
        s.countdown.remaining_sec = remaining_sec(s.countdown.ends_at, now);
        if s.countdown.remaining_sec <= 0 {
            s.countdown.active = false;
            s.countdown.ends_at = None;
            s.countdown.remaining_sec = 0;
            s.timer_zero_pending.push("countdown".into());
        }
    }
    if s.games.coin_match.active {
        if let Some(ends) = s.games.coin_match.ends_at {
            if ends <= now { s.games.coin_match.active = false; }
        }
    }
    // Likeathon adalah peringkat liker yang meluruh berkala.
    if s.games.likeathon.active && s.config.likeathon.decay_percent > 0 {
        let step = s.config.likeathon.decay_sec.max(1) * 1000;
        if s.games.likeathon.last_decay_at == 0 {
            s.games.likeathon.last_decay_at = now;
        }
        let steps = now.saturating_sub(s.games.likeathon.last_decay_at) / step;
        if steps > 0 {
            s.games.likeathon.last_decay_at += steps * step;
            let keep = (1.0 - s.config.likeathon.decay_percent.min(100) as f64 / 100.0)
                .powi(steps.min(10_000) as i32);
            for item in &mut s.games.likeathon.ranking { item.score *= keep; }
            s.games.likeathon.ranking.retain(|x| x.score >= 0.5);
        }
    }
}

fn effect(kind: &str, status: &str, value: &str, target: &str, amount: i64) -> Value {
    json!({
        "kind": kind, "type": kind, "status": status,
        "value": value, "text": value, "target": target, "amount": amount,
    })
}

fn spin_wheel(s: &mut Inner) -> Value {
    if s.games.wheel.items.is_empty() {
        s.games.wheel.items = s.config.wheel_items.clone();
    }
    let n = s.games.wheel.items.len().max(1);
    let mut rng = Rng::seeded(now_ms() ^ s.games.wheel.spin_id.wrapping_mul(0x9E37_79B9));
    let index = rng.below(n as u64) as usize;
    let result = s.games.wheel.items.get(index).cloned().unwrap_or_default();
    s.games.wheel.rotation = wheel_rotation(s.games.wheel.rotation, n, index);
    s.games.wheel.last_result = result.clone();
    s.games.wheel.spin_id += 1;
    s.games.wheel.spinning = true;
    s.games.wheel.spin_at = now_ms();
    let mut e = effect("wheel", "done", &result, "", 0);
    e["spinId"] = json!(s.games.wheel.spin_id);
    e["rotation"] = json!(s.games.wheel.rotation);
    e["index"] = json!(index);
    e
}

fn wheel_rotation(rotation: f64, n: usize, index: usize) -> f64 {
    // Konvensi gambar: item searah jarum jam dari atas, penunjuk di atas.
    let segment = 360.0 / n.max(1) as f64;
    let wanted = (360.0 - (index as f64 * segment + segment / 2.0)).rem_euclid(360.0);
    rotation + 1440.0 + (wanted - rotation.rem_euclid(360.0)).rem_euclid(360.0)
}

fn system_event(text: &str) -> Event {
    Event {
        id: 0, time: now_ms(), kind: "system".into(), user: None,
        text: truncate_text(text, 200), gift_name: String::new(),
        coins: 0, count: 0, total: None,
    }
}

/// Putar satu roda bernama, catat hasilnya, lalu jalankan preset aksi dan
/// aksi inline segmen yang menang. Efek roda masuk effects lebih dulu.
fn spin_named_wheel(
    s: &mut Inner,
    id: &str,
    ev: &Event,
    effects: &mut Vec<Value>,
    external: &mut Vec<ExternalTask>,
) -> Option<Value> {
    let wheel = s.config.wheels.iter().find(|w| w.id == id)?.clone();
    if wheel.segments.is_empty() {
        return None;
    }
    if s.wheel_depth >= 4 {
        // Segmen yang memutar roda lain berhenti di empat tingkat.
        let e = effect("wheel", "error", "Roda berantai terlalu dalam", id, 0);
        effects.push(e.clone());
        return Some(e);
    }
    if !s.games.wheels.iter().any(|w| w.id == id) {
        s.games.wheels.push(NamedWheelState {
            id: wheel.id.clone(), name: wheel.name.clone(),
            segments: wheel.segments.clone(), ..NamedWheelState::default()
        });
    }
    let state = s.games.wheels.iter_mut().find(|w| w.id == id).unwrap();
    state.name = wheel.name.clone();
    state.segments = wheel.segments.clone();
    let mut rng = Rng::seeded(now_ms() ^ state.spin_id.wrapping_mul(0x9E37_79B9) ^ id.len() as u64);
    let index = rng.below(wheel.segments.len() as u64) as usize;
    let segment = wheel.segments[index].clone();
    state.rotation = wheel_rotation(state.rotation, wheel.segments.len(), index);
    state.last_result = segment.text.clone();
    state.last_index = Some(index);
    state.last_user = ev.user.as_ref().map(|u| u.unique_id.clone()).unwrap_or_default();
    state.spin_id += 1;
    state.spinning = true;
    state.spin_at = now_ms();
    let mut e = effect("wheel", "done", &segment.text, id, 0);
    e["wheelId"] = json!(wheel.id);
    e["wheelName"] = json!(wheel.name);
    e["spinId"] = json!(state.spin_id);
    e["rotation"] = json!(state.rotation);
    e["index"] = json!(index);
    e["color"] = json!(segment.color);
    e["user"] = json!(state.last_user);
    effects.push(e.clone());
    let rule = Rule {
        id: format!("wheel:{}", wheel.id), name: wheel.name.clone(), ..Rule::default()
    };
    s.wheel_depth += 1;
    if let Some(preset) = s.config.actions.iter().find(|a| a.id == segment.action_id).cloned() {
        run_actions(s, &rule, &preset.actions, ev, effects, external);
    }
    if !segment.actions.is_empty() {
        run_actions(s, &rule, &segment.actions, ev, effects, external);
    }
    s.wheel_depth -= 1;
    Some(e)
}

fn process_wheels(
    s: &mut Inner,
    ev: &Event,
    command: Option<&Command>,
    effects: &mut Vec<Value>,
    external: &mut Vec<ExternalTask>,
) {
    let ids: Vec<String> = s.config.wheels.iter().filter(|w| {
        w.enabled
            && if w.trigger == "command" { command.is_some() } else { ev.kind == w.trigger }
            && (w.gift_name.is_empty() || w.gift_name.eq_ignore_ascii_case(&ev.gift_name))
            && (w.keyword.is_empty() || format!(
                "{} {} {}", ev.text, ev.gift_name,
                command.map(|c| c.trigger.as_str()).unwrap_or("")
            ).to_ascii_lowercase().contains(&w.keyword.to_ascii_lowercase()))
    }).map(|w| w.id.clone()).collect();
    for id in ids {
        spin_named_wheel(s, &id, ev, effects, external);
    }
}

/// Tahap challenge yang baru terlewati memberi hadiahnya sekali, urut.
/// Tanpa tahap perilaku lama: challenge mati saat target tercapai.
fn process_challenge_stages(
    s: &mut Inner,
    ev: &Event,
    effects: &mut Vec<Value>,
    external: &mut Vec<ExternalTask>,
) {
    if !s.games.challenge.active {
        return;
    }
    while let Some(stage) = s.config.challenge.stages.get(s.games.challenge.stage_index).cloned() {
        if s.games.challenge.current < stage.target as i64 {
            break;
        }
        s.games.challenge.stage_index += 1;
        s.games.challenge.completed_stages.push(stage.title.clone());
        s.games.challenge.last_reward = if stage.reward.is_empty() {
            stage.title.clone()
        } else {
            stage.reward.clone()
        };
        let mut e = effect("challengeStage", "done", &s.games.challenge.last_reward.clone(), &stage.title, stage.target as i64);
        e["stage"] = json!(s.games.challenge.stage_index);
        e["title"] = json!(stage.title);
        e["reward"] = json!(stage.reward);
        e["target"] = json!(stage.target);
        e["current"] = json!(s.games.challenge.current);
        effects.push(e);
        let rule = Rule {
            id: format!("challenge:{}", s.games.challenge.stage_index),
            name: stage.title.clone(), ..Rule::default()
        };
        if let Some(preset) = s.config.actions.iter().find(|a| a.id == stage.action_id).cloned() {
            run_actions(s, &rule, &preset.actions, ev, effects, external);
        }
        if !stage.actions.is_empty() {
            run_actions(s, &rule, &stage.actions, ev, effects, external);
        }
    }
    let final_target = s.games.challenge.target
        .max(s.config.challenge.stages.last().map(|x| x.target).unwrap_or(0));
    if s.games.challenge.current >= final_target as i64 {
        s.games.challenge.active = false;
    }
}

fn apply_timer_preset(s: &mut Inner, id: &str, kind: Option<&str>) -> Result<TimerPreset, String> {
    let preset = s.config.timer_presets.iter().find(|p| p.id == id).cloned()
        .ok_or_else(|| format!("Preset timer tidak ditemukan: {id}"))?;
    if let Some(kind) = kind {
        if preset.kind != kind {
            return Err(format!("Preset {} adalah {}, bukan {kind}", preset.id, preset.kind));
        }
    }
    if preset.kind == "countdown" {
        let seconds = if preset.seconds > 0 { preset.seconds } else { s.config.countdown.duration_sec as i64 };
        let label = if preset.label.is_empty() { preset.name.clone() } else { preset.label.clone() };
        start_countdown(s, seconds, &label);
    } else {
        if let Some(sub) = &preset.subathon {
            s.config.subathon = sub.clone();
            s.config_dirty = true;
        }
        let seconds = if preset.seconds > 0 { preset.seconds } else { s.config.subathon.initial_sec };
        start_subathon(s, seconds);
    }
    Ok(preset)
}

fn start_subathon(s: &mut Inner, seconds: i64) {
    let seconds = seconds.clamp(0, 604_800);
    s.games.subathon = SubathonState {
        active: seconds > 0,
        paused: false,
        ends_at: (seconds > 0).then(|| now_ms() + seconds as u64 * 1000),
        remaining_sec: seconds,
        total_added_sec: 0,
    };
}

fn add_subathon_seconds(s: &mut Inner, seconds: i64) {
    if !s.games.subathon.active {
        start_subathon(s, s.config.subathon.initial_sec);
        if !s.games.subathon.active {
            return;
        }
    }
    let now = now_ms();
    refresh_timers(s, now);
    if !s.games.subathon.active {
        return;
    }
    s.games.subathon.total_added_sec = s.games.subathon.total_added_sec.saturating_add(seconds);
    if s.games.subathon.paused {
        s.games.subathon.remaining_sec = (s.games.subathon.remaining_sec + seconds).max(0);
        if s.games.subathon.remaining_sec == 0 {
            s.games.subathon.active = false;
        }
    } else {
        let ends = s.games.subathon.ends_at.unwrap_or(now) as i64 + seconds.saturating_mul(1000);
        s.games.subathon.ends_at = Some(ends.max(now as i64) as u64);
        refresh_timers(s, now);
    }
}

fn subathon_event_seconds(all: &Config, ev: &Event) -> i64 {
    let config = &all.subathon;
    match ev.kind.as_str() {
        "gift" => config
            .gift_seconds
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(&ev.gift_name))
            .map(|(_, sec)| sec.saturating_mul(ev.count.max(1) as i64))
            .or_else(|| all.gift_groups.iter()
                .find(|g| g.gifts.iter().any(|x| x.eq_ignore_ascii_case(&ev.gift_name)))
                .map(|g| g.subathon_sec.saturating_mul(ev.count.max(1) as i64)))
            .unwrap_or_else(|| config.per_coin_sec.saturating_mul(event_total_coins(ev) as i64)),
        "follow" => config.follow_sec,
        "share" => config.share_sec,
        "like" => config.like_sec,
        "chat" => config.chat_sec,
        "subscribe" => config.subscribe_sec,
        _ => 0,
    }
}

fn challenge_event_amount(event_kind: &str, ev: &Event) -> i64 {
    if event_kind == "coins" {
        return event_total_coins(ev) as i64;
    }
    if event_kind != ev.kind {
        return 0;
    }
    match ev.kind.as_str() {
        "gift" | "like" => ev.count.max(1) as i64,
        "roomUser" => 0,
        _ => 1,
    }
}

fn apply_games_event(s: &mut Inner, ev: &Event, effects: &mut Vec<Value>, external: &mut Vec<ExternalTask>) {
    refresh_timers(s, ev.time);
    if s.games.subathon.active {
        let base = subathon_event_seconds(&s.config, ev);
        if base != 0 {
            let boosted = base.saturating_mul(100 + s.config.subathon.boost_percent) / 100;
            let (lo, hi) = (s.config.subathon.random_min_sec, s.config.subathon.random_sec);
            let random = if hi > lo {
                let mut rng = Rng::seeded(ev.time ^ ev.id.wrapping_mul(0x85EB_CA6B));
                lo + rng.below((hi - lo) as u64 + 1) as i64
            } else {
                lo
            };
            add_subathon_seconds(s, boosted + random);
        }
    }
    if s.games.challenge.active {
        let amount = challenge_event_amount(&s.games.challenge.event_kind.clone(), ev);
        s.games.challenge.current = (s.games.challenge.current + amount).max(0);
        if amount != 0 {
            process_challenge_stages(s, ev, effects, external);
        }
    }
    if s.games.likeathon.active && ev.kind == "like" {
        s.games.likeathon.current = s.games.likeathon.current.saturating_add(ev.count.max(1));
        if let Some(user) = &ev.user {
            if let Some(item) = s.games.likeathon.ranking.iter_mut()
                .find(|x| viewer_key(&x.unique_id) == viewer_key(&user.unique_id)) {
                item.score += ev.count.max(1) as f64;
                item.likes = item.likes.saturating_add(ev.count.max(1));
            } else {
                s.games.likeathon.ranking.push(LikeScore {
                    unique_id: user.unique_id.clone(), nickname: user.nickname.clone(),
                    score: ev.count.max(1) as f64, likes: ev.count.max(1),
                });
            }
            s.games.likeathon.ranking.sort_by(|a, b| b.score.partial_cmp(&a.score).unwrap_or(std::cmp::Ordering::Equal));
            s.games.likeathon.ranking.truncate(50);
        }
    }
    if ev.kind != "gift" { return; }
    let total = event_total_coins(ev);
    let user_name = ev.user.as_ref().map(|u| u.unique_id.clone()).unwrap_or_default();
    let nickname = ev.user.as_ref().map(|u| u.nickname.clone()).unwrap_or_default();
    let jar = &s.config.coin_jar;
    if jar.enabled && total >= jar.min_coins
        && (jar.gifts.is_empty() || jar.gifts.iter().any(|g| g.eq_ignore_ascii_case(&ev.gift_name))) {
        s.games.coin_jar.total_coins = s.games.coin_jar.total_coins.saturating_add(total);
        s.games.coin_jar.count = s.games.coin_jar.count.saturating_add(ev.count.max(1));
        s.games.coin_jar.last_gift = ev.gift_name.clone();
        s.games.coin_jar.last_user = user_name.clone();
    }
    if s.games.coin_match.active && !user_name.is_empty() {
        // Lelang lokal sederhana:
        // koin gift menumpuk per penonton dan yang tertinggi memimpin.
        if let Some(bid) = s.games.coin_match.bids.iter_mut()
            .find(|x| viewer_key(&x.unique_id) == viewer_key(&user_name)) {
            bid.coins = bid.coins.saturating_add(total);
        } else {
            s.games.coin_match.bids.push(Bid { unique_id: user_name.clone(), nickname, coins: total });
        }
        s.games.coin_match.bids.sort_by(|a, b| b.coins.cmp(&a.coins));
        s.games.coin_match.bids.truncate(50);
        s.games.coin_match.total_coins = s.games.coin_match.total_coins.saturating_add(total);
        s.games.coin_match.leader = s.games.coin_match.bids.first().map(|b| b.unique_id.clone()).unwrap_or_default();
    }
    if s.games.gift_battle.active {
        let amount = if s.config.gift_battle.score_by == "count" { ev.count.max(1) } else { total };
        if ev.gift_name.eq_ignore_ascii_case(&s.config.gift_battle.gift_a) {
            s.games.gift_battle.score_a = s.games.gift_battle.score_a.saturating_add(amount);
        } else if ev.gift_name.eq_ignore_ascii_case(&s.config.gift_battle.gift_b) {
            s.games.gift_battle.score_b = s.games.gift_battle.score_b.saturating_add(amount);
        }
        let target = s.config.gift_battle.target;
        if s.games.gift_battle.winner.is_empty()
            && (s.games.gift_battle.score_a >= target || s.games.gift_battle.score_b >= target) {
            let a_wins = s.games.gift_battle.score_a >= s.games.gift_battle.score_b;
            s.games.gift_battle.winner = if a_wins { s.config.gift_battle.label_a.clone() } else { s.config.gift_battle.label_b.clone() };
            s.games.gift_battle.active = false;
            effects.push(effect("giftBattle", "done", &s.games.gift_battle.winner.clone(), "", 0));
        }
    }
}

fn start_countdown(s: &mut Inner, seconds: i64, label: &str) {
    let seconds = seconds.clamp(0, 604_800);
    if !label.trim().is_empty() {
        s.countdown.label = truncate_text(label.trim(), 80);
    }
    s.countdown.active = seconds > 0;
    s.countdown.paused = false;
    s.countdown.remaining_sec = seconds;
    s.countdown.ends_at = (seconds > 0).then(|| now_ms() + seconds as u64 * 1000);
}

// ---------- Goal, variabel, commands ----------

fn goal_current(s: &Inner, name: &str) -> i64 {
    let c = &s.counters;
    match name {
        "likes" => c.likes as i64,
        "follows" => c.follows as i64,
        "gifts" => c.gifts as i64,
        "coins" => c.coins as i64,
        "shares" => c.shares as i64,
        "viewers" => c.viewers as i64,
        "subs" => c.subs as i64,
        "points" => c.points_earned as i64,
        _ => s.config.goals.get(name).map(|g| g.value).unwrap_or(0),
    }
}

fn set_goal_value(s: &mut Inner, name: &str, value: i64) -> bool {
    if s.config.goals.get(name).is_none() {
        return false;
    }
    let value = value.clamp(0, 1_000_000_000);
    let n = value as u64;
    match name {
        "likes" => s.counters.likes = n,
        "follows" => s.counters.follows = n,
        "gifts" => s.counters.gifts = n,
        "coins" => s.counters.coins = n,
        "shares" => s.counters.shares = n,
        "viewers" => {
            s.counters.viewers = n;
            s.counters.peak_viewers = s.counters.peak_viewers.max(n);
        }
        "subs" => s.counters.subs = n,
        "points" => s.counters.points_earned = n,
        _ => {
            if let Some(goal) = s.config.goals.get_mut(name) {
                goal.value = value;
            }
            s.config_dirty = true;
        }
    }
    if goal_current(s, name) < s.config.goals.get(name).map(|g| g.target as i64).unwrap_or(0) {
        s.completed_goals.remove(name);
    }
    true
}

fn current_song_text(s: &Inner) -> String {
    match s.data.song_queue.iter().find(|x| x.status != "done") {
        Some(song) if !song.title.is_empty() && !song.artist.is_empty() => {
            format!("{} - {}", song.title, song.artist)
        }
        Some(song) if !song.title.is_empty() => song.title.clone(),
        Some(song) => song.query.clone(),
        None => "belum ada lagu di antrean".into(),
    }
}

fn format_uptime(started_at: Option<u64>, now: u64) -> String {
    let Some(start) = started_at else { return "belum mulai".into() };
    let sec = now.saturating_sub(start) / 1000;
    if sec >= 3600 {
        format!("{} jam {} menit", sec / 3600, (sec % 3600) / 60)
    } else if sec >= 60 {
        format!("{} menit {} detik", sec / 60, sec % 60)
    } else {
        format!("{sec} detik")
    }
}

fn expand_variables(template: &str, vars: &[(String, String)]) -> String {
    let mut out = template.to_string();
    for (key, value) in vars {
        out = out.replace(&format!("{{{key}}}"), value);
    }
    truncate_text(&out, 500)
}

fn event_vars(s: &Inner, ev: &Event, args: &str) -> Vec<(String, String)> {
    let viewer = viewer_of(s, ev);
    let user = ev
        .user
        .as_ref()
        .map(|u| if u.nickname.is_empty() { u.unique_id.clone() } else { u.nickname.clone() })
        .unwrap_or_else(|| "penonton".into());
    [
        ("user", user),
        ("uniqueId", ev.user.as_ref().map(|u| u.unique_id.clone()).unwrap_or_default()),
        ("points", viewer.map(|v| v.points).unwrap_or(0).to_string()),
        ("level", viewer.map(|v| v.level).unwrap_or(1).to_string()),
        ("song", current_song_text(s)),
        ("uptime", format_uptime(s.started_at, ev.time)),
        ("viewers", s.counters.viewers.to_string()),
        ("likes", s.counters.likes.to_string()),
        ("coins", s.counters.coins.to_string()),
        ("args", args.to_string()),
        ("gift", ev.gift_name.clone()),
        ("count", ev.count.max(1).to_string()),
        ("text", ev.text.clone()),
        ("comment", ev.text.clone()),
        ("nickname", ev.user.as_ref().map(|u| u.nickname.clone()).unwrap_or_default()),
        ("giftname", ev.gift_name.clone()),
        ("repeatcount", ev.count.max(1).to_string()),
        ("eventCoins", event_total_coins(ev).to_string()),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v))
    .collect()
}

fn cooldown_ready(last: Option<u64>, now: u64, cooldown_ms: u64) -> bool {
    match last {
        None => true,
        Some(t) => now.saturating_sub(t) >= cooldown_ms,
    }
}

fn match_command(commands: &[Command], text: &str) -> Option<Command> {
    let first = text.trim().split_whitespace().next()?;
    commands
        .iter()
        .find(|c| c.enabled && c.trigger.eq_ignore_ascii_case(first))
        .cloned()
}

fn add_song_request(s: &mut Inner, user: &str, query: &str) -> SongRequest {
    let song = SongRequest {
        id: s.next_data_id(),
        time: now_ms(),
        user: truncate_text(user, 64),
        query: truncate_text(query.trim(), 200),
        uri: String::new(),
        title: String::new(),
        artist: String::new(),
        // Antrean lokal selalu jadi dulu; Spotify dicoba sesudahnya di thread lain.
        status: "local".into(),
    };
    push_capped(&mut s.data.song_queue, song.clone(), 200);
    s.data_dirty = true;
    song
}

fn vote_poll(s: &mut Inner, goal_name: Option<&str>, option: &str) -> Option<String> {
    let names: Vec<&str> = match goal_name {
        Some(name) => vec![name],
        None => vec!["custom1", "custom2", "custom3"],
    };
    for name in names {
        let Some(goal) = s.config.goals.get_mut(name) else { continue };
        if goal.poll_options.is_empty() {
            continue;
        }
        let option = option.trim();
        let index = option
            .parse::<usize>()
            .ok()
            .and_then(|n| n.checked_sub(1))
            .filter(|i| *i < goal.poll_options.len())
            .or_else(|| goal.poll_options.iter().position(|o| o.eq_ignore_ascii_case(option)));
        let Some(index) = index else { continue };
        goal.poll_votes.resize(goal.poll_options.len(), 0);
        goal.poll_votes[index] = goal.poll_votes[index].saturating_add(1);
        goal.value = goal.poll_votes.iter().sum::<u64>() as i64;
        let answer = format!("Suara untuk {} tercatat ({} suara).", goal.poll_options[index], goal.poll_votes[index]);
        s.config_dirty = true;
        return Some(answer);
    }
    None
}

fn process_command(
    s: &mut Inner,
    ev: &Event,
    effects: &mut Vec<Value>,
    external: &mut Vec<ExternalTask>,
) -> Option<Command> {
    let text = ev.text.trim();
    let first = text.split_whitespace().next()?;
    let args = text[first.len()..].trim().to_string();
    let unique_id = ev.user.as_ref().map(|u| u.unique_id.clone()).unwrap_or_default();
    let user_key = if unique_id.is_empty() { "anon".to_string() } else { viewer_key(&unique_id) };

    if let Some(custom) = match_command(&s.config.commands, text) {
        let key = format!("{}|{user_key}", custom.trigger.to_ascii_lowercase());
        if !cooldown_ready(s.cooldowns.get(&key).copied(), ev.time, custom.cooldown_sec * 1000) {
            return None;
        }
        s.cooldowns.insert(key, ev.time);
        let points = viewer_of(s, ev).map(|v| v.points).unwrap_or(0);
        if custom.cost > 0 && points < custom.cost as i64 {
            let response = format!(
                "Poin kamu {points}, perintah {} butuh {} poin.",
                custom.trigger, custom.cost
            );
            add_reply(s, &unique_id, &response);
            return Some(Command { response, ..custom });
        }
        if custom.cost > 0 {
            add_points(s, &unique_id, -(custom.cost as i64));
        }
        let response = expand_variables(&custom.response, &event_vars(s, ev, &args));
        add_reply(s, &unique_id, &response);
        return Some(Command { response, ..custom });
    }

    let trigger = first.to_ascii_lowercase();
    let cooldown_sec = match trigger.as_str() {
        "!points" | "!level" | "!song" | "!uptime" | "!viewers" | "!vote" => 3,
        "!sr" | "!songrequest" | "!play" => 10,
        "!wheel" | "!spin" => 10,
        _ => return None,
    };
    let key = format!("{trigger}|{user_key}");
    if !cooldown_ready(s.cooldowns.get(&key).copied(), ev.time, cooldown_sec * 1000) {
        return None;
    }
    s.cooldowns.insert(key, ev.time);
    let viewer = viewer_of(s, ev).cloned();
    let name = ev
        .user
        .as_ref()
        .map(|u| if u.nickname.is_empty() { u.unique_id.clone() } else { u.nickname.clone() })
        .unwrap_or_else(|| "penonton".into());
    let response = match trigger.as_str() {
        "!points" => format!("{name} punya {} {}.", viewer.as_ref().map(|v| v.points).unwrap_or(0), s.config.points.currency_name),
        "!level" => format!(
            "{name} level {} dengan {} poin.",
            viewer.as_ref().map(|v| v.level).unwrap_or(1),
            viewer.as_ref().map(|v| v.points).unwrap_or(0)
        ),
        "!song" => format!("Lagu terdepan di antrean: {}.", current_song_text(s)),
        "!sr" | "!songrequest" | "!play" => {
            let cost = s.config.points.song_cost;
            if args.is_empty() {
                "Pakai !play judul lagu untuk minta lagu.".into()
            } else if cost > 0 && viewer.as_ref().map(|v| v.points).unwrap_or(0) < cost as i64 {
                format!("Minta lagu butuh {cost} {}.", s.config.points.currency_name)
            } else {
                if cost > 0 { add_points_reason(s, &unique_id, -(cost as i64), "minta lagu"); }
                let song = add_song_request(s, &unique_id, &args);
                external.push(ExternalTask::SpotifyRequest { id: song.id, query: song.query.clone() });
                format!("Permintaan lagu {} masuk antrean lokal.", song.query)
            }
        }
        "!uptime" => format!("Live sudah jalan {}.", format_uptime(s.started_at, ev.time)),
        "!viewers" => format!("Sekarang {} penonton, puncak {}.", s.counters.viewers, s.counters.peak_viewers),
        "!wheel" | "!spin" => {
            let cost = s.config.points.wheel_cost;
            if cost > 0 && viewer.as_ref().map(|v| v.points).unwrap_or(0) < cost as i64 {
                format!("Putar wheel butuh {cost} {}.", s.config.points.currency_name)
            } else {
            if cost > 0 { add_points_reason(s, &unique_id, -(cost as i64), "wheel"); }
            let e = spin_wheel(s);
            let result = e.get("value").and_then(Value::as_str).unwrap_or("").to_string();
            effects.push(e);
            format!("Wheel berhenti di: {result}.")
            }
        }
        "!vote" => vote_poll(s, None, &args)
            .unwrap_or_else(|| "Belum ada poll aktif atau pilihan tidak dikenal. Pakai !vote 1.".into()),
        _ => return None,
    };
    add_reply(s, &unique_id, &response);
    Some(Command {
        trigger: first.to_string(),
        response,
        cooldown_sec,
        cost: 0,
        enabled: true,
    })
}

// ---------- TTS ----------

fn listed(list: &[String], unique_id: &str) -> bool {
    list.iter().any(|x| viewer_key(x) == viewer_key(unique_id))
}

fn clean_tts_text(text: &str) -> String {
    text.split_whitespace()
        .filter(|w| {
            let lower = w.to_ascii_lowercase();
            !(lower.starts_with("http://") || lower.starts_with("https://") || lower.starts_with("www."))
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Keputusan TTS chat. Ok berisi teks bersih siap dibacakan, Err alasan
/// yang masuk ttsLog. Moderator (bila diizinkan) dan special users lolos
/// filter kata, spam, cooldown, dan biaya poin.
fn tts_decision(
    config: &TtsConfig,
    user: &User,
    text: &str,
    last: Option<&(u64, String)>,
    now: u64,
    points: i64,
) -> Result<String, String> {
    let bypass = listed(&config.special_users, &user.unique_id)
        || (config.moderator_bypass && user.moderator);
    if listed(&config.blocked_users, &user.unique_id) && !bypass {
        return Err("pengguna diblokir".into());
    }
    if !config.allowed_users.is_empty() && !listed(&config.allowed_users, &user.unique_id) && !bypass {
        return Err("pengguna tidak di daftar yang diizinkan".into());
    }
    let clean = clean_tts_text(text);
    if clean.is_empty() {
        return Err("teks kosong sesudah dibersihkan".into());
    }
    if !bypass {
        let lower = clean.to_ascii_lowercase();
        for banned in &config.banned_words {
            let banned_lower = banned.to_ascii_lowercase();
            if banned_lower.is_empty() || !lower.contains(&banned_lower) {
                continue;
            }
            // Kata yang diizinkan adalah pengecualian: banned di dalam frasa
            // yang diizinkan dan memang muncul di pesan tidak memblokir.
            let excepted = config.allowed_words.iter().any(|allowed| {
                let allowed_lower = allowed.to_ascii_lowercase();
                allowed_lower.contains(&banned_lower) && lower.contains(&allowed_lower)
            });
            if !excepted {
                return Err(format!("kata terlarang: {banned}"));
            }
        }
        if config.block_other_alphabets
            && clean.chars().any(|c| c.is_alphabetic() && !matches!(c, 'a'..='z' | 'A'..='Z' | '\u{c0}'..='\u{24f}'))
        {
            return Err("alfabet lain diblokir".into());
        }
        if let Some((at, previous)) = last {
            if config.spam_protection
                && previous.eq_ignore_ascii_case(&clean)
                && now.saturating_sub(*at) < 30_000
            {
                return Err("spam duplikat".into());
            }
            if !cooldown_ready(Some(*at), now, config.cooldown_ms) {
                return Err("cooldown TTS".into());
            }
        }
        if config.special_letter_spam_protection && special_letter_spam(&clean) {
            return Err("spam huruf khusus".into());
        }
        if config.charge_points > 0 && points < config.charge_points as i64 {
            return Err("poin tidak cukup untuk TTS".into());
        }
    }
    Ok(truncate_text(&clean, config.max_length))
}

/// Spam huruf khusus yang sederhana dan bisa ditebak: satu karakter sama
/// enam kali berurutan, atau pesan delapan karakter lebih yang simbolnya
/// lebih dari separuh. Bukan pendeteksi spam umum.
fn special_letter_spam(text: &str) -> bool {
    let chars: Vec<char> = text.chars().collect();
    let mut run = 1;
    for pair in chars.windows(2) {
        run = if pair[0] == pair[1] && !pair[0].is_whitespace() { run + 1 } else { 1 };
        if run >= 6 { return true; }
    }
    let solid: Vec<char> = chars.into_iter().filter(|c| !c.is_whitespace()).collect();
    solid.len() >= 8
        && solid.iter().filter(|c| !c.is_alphanumeric()).count() * 2 > solid.len()
}

/// Teks chat yang layak TTS menurut tipe command. None berarti bukan calon.
fn tts_chat_text(config: &TtsConfig, text: &str) -> Option<String> {
    let text = text.trim();
    if text.starts_with('!') {
        return None;
    }
    match config.command_type.as_str() {
        "dot" => text.strip_prefix('.').map(|t| t.trim().to_string()),
        "slash" => text.strip_prefix('/').map(|t| t.trim().to_string()),
        _ => Some(text.to_string()),
    }
    .filter(|t| !t.is_empty())
}

fn tts_effect(s: &mut Inner, ev: &Event) -> Option<Value> {
    if !s.config.alerts.tts_enabled {
        return None;
    }
    let user = ev.user.clone()?;
    let name = if user.nickname.is_empty() { user.unique_id.clone() } else { user.nickname.clone() };
    let _ = &name;
    let vars = event_vars(s, ev, "");
    let (raw, is_chat) = match ev.kind.as_str() {
        "chat" if s.config.alerts.tts_chat => match tts_chat_text(&s.config.tts, &ev.text) {
            Some(text) => (text, true),
            None => return None,
        },
        "gift" if s.config.alerts.tts_gift && event_total_coins(ev) >= s.config.tts.min_gift_coins => {
            (expand_variables(&s.config.tts.gift_template.clone(), &vars), false)
        }
        "follow" if s.config.alerts.tts_follow => (expand_variables(&s.config.tts.follow_template.clone(), &vars), false),
        "subscribe" => (expand_variables(&s.config.tts.subscribe_template.clone(), &vars), false),
        "member" if s.config.tts.join_enabled => {
            // Pengumuman join sekali per penonton per stream.
            if !s.join_announced.insert(viewer_key(&user.unique_id)) { return None; }
            (expand_variables(&s.config.tts.join_template.clone(), &vars), false)
        }
        _ => return None,
    };
    let key = viewer_key(&user.unique_id);
    let bypass = listed(&s.config.tts.special_users, &user.unique_id)
        || (s.config.tts.moderator_bypass && user.moderator);
    let group_ok = s.config.tts.groups.is_empty() || bypass
        || s.config.tts.groups.iter().any(|g| user_in_group(s, g, ev));
    let decision = if !group_ok {
        Err("kelompok TTS tidak diizinkan".into())
    } else if is_chat {
        let points = viewer_of(s, ev).map(|v| v.points).unwrap_or(0);
        tts_decision(&s.config.tts, &user, &raw, s.tts_last.get(&key), ev.time, points)
    } else if listed(&s.config.tts.blocked_users, &user.unique_id) {
        Err("pengguna diblokir".into())
    } else {
        Ok(truncate_text(&clean_tts_text(&raw), s.config.tts.max_length))
    };
    s.tts_queue.retain(|t| ev.time.saturating_sub(*t) < 30_000);
    let decision = if decision.is_ok() && s.tts_queue.len() >= s.config.tts.queue_limit {
        Err("antrean TTS penuh".into())
    } else { decision };
    match decision {
        Ok(clean) => {
            let clean = if is_chat {
                let mut vars = event_vars(s, ev, "");
                if let Some(v) = vars.iter_mut().find(|(k, _)| k == "text") { v.1 = clean.clone(); }
                truncate_text(&expand_variables(&s.config.tts.chat_template.clone(), &vars), s.config.tts.max_length)
            } else { clean };
            s.tts_queue.push(ev.time);
            if is_chat && s.config.tts.charge_points > 0 {
                let bypass = listed(&s.config.tts.special_users, &user.unique_id)
                    || (s.config.tts.moderator_bypass && user.moderator);
                if !bypass {
                    add_points(s, &user.unique_id, -(s.config.tts.charge_points as i64));
                }
            }
            s.tts_last.insert(key, (ev.time, clean.clone()));
            Some(json!({
                "kind": "tts", "type": "tts", "status": "queued",
                "value": clean, "text": clean, "target": "", "amount": 0,
                "user": user.unique_id,
                "voice": s.config.tts.viewer_voices.iter()
                    .find(|(k, _)| viewer_key(k) == viewer_key(&user.unique_id))
                    .map(|(_, v)| v.clone()).unwrap_or_else(|| s.config.tts.voice.clone()),
                "rate": s.config.tts.rate,
                "pitch": s.config.tts.pitch, "volume": s.config.tts.volume,
            }))
        }
        Err(reason) => {
            push_capped(
                &mut s.data.tts_log,
                TtsLog {
                    time: ev.time,
                    user: user.unique_id.clone(),
                    text: truncate_text(&raw, 300),
                    reason,
                },
                200,
            );
            s.data_dirty = true;
            None
        }
    }
}

// ---------- Rules ----------

fn user_in_group(s: &Inner, group: &str, ev: &Event) -> bool {
    let Some(user) = &ev.user else { return false };
    let viewer = viewer_of(s, ev);
    match group {
        "follower" => user.follower || ev.kind == "follow" || viewer.map(|v| v.follows > 0).unwrap_or(false),
        "subscriber" => user.subscriber || ev.kind == "subscribe" || viewer.map(|v| v.subscriber).unwrap_or(false),
        "moderator" => user.moderator || viewer.map(|v| v.moderator).unwrap_or(false),
        "topGifter" => {
            let mine = s.session_viewers.get(&viewer_key(&user.unique_id)).map(|v| v.coins).unwrap_or(0);
            mine > 0 && s.session_viewers.values().all(|v| v.coins <= mine)
        }
        _ => false,
    }
}

fn actor_matches(s: &Inner, rule: &Rule, ev: &Event) -> bool {
    let Some(user) = &ev.user else { return rule.actor == "all" };
    match rule.actor.as_str() {
        "specific" => viewer_key(&rule.actor_user) == viewer_key(&user.unique_id),
        "follower" | "subscriber" | "moderator" | "topGifter" => user_in_group(s, &rule.actor, ev),
        _ => true,
    }
}

fn rule_matches(s: &Inner, rule: &Rule, ev: &Event, command: Option<&Command>, first_activity: bool) -> bool {
    if !rule.enabled || (rule.first_activity && !first_activity) || !actor_matches(s, rule, ev) {
        return false;
    }
    let trigger_ok = match rule.trigger.as_str() {
        "command" => command.is_some(),
        "goal" | "timer" => false, // dijalankan jalur goal dan timer sendiri
        other => ev.kind == other,
    };
    if !trigger_ok {
        return false;
    }
    if !rule.gift_name.is_empty() && !rule.gift_name.eq_ignore_ascii_case(&ev.gift_name) {
        return false;
    }
    if rule.min_coins > 0 && event_total_coins(ev) < rule.min_coins {
        return false;
    }
    let count = if matches!(ev.kind.as_str(), "gift" | "like") { ev.count.max(1) } else { 1 };
    if count < rule.min_count {
        return false;
    }
    let total = match ev.kind.as_str() {
        "like" => s.counters.likes,
        "gift" => s.counters.coins,
        "follow" => s.counters.follows,
        "share" => s.counters.shares,
        "member" => s.counters.members,
        "subscribe" => s.counters.subs,
        _ => s.counters.chats,
    };
    if total < rule.min_total {
        return false;
    }
    if !rule.keyword.is_empty() {
        let haystack = format!(
            "{} {} {}",
            ev.text,
            ev.gift_name,
            command.map(|c| c.trigger.as_str()).unwrap_or("")
        )
        .to_ascii_lowercase();
        if !haystack.contains(&rule.keyword.to_ascii_lowercase()) {
            return false;
        }
    }
    true
}

fn select_rules(s: &Inner, ev: &Event, command: Option<&Command>, first_activity: bool) -> Vec<Rule> {
    if !s.config.alerts_enabled {
        return Vec::new();
    }
    let mut rules: Vec<Rule> = s
        .config
        .rules
        .iter()
        .filter(|r| rule_matches(s, r, ev, command, first_activity))
        .cloned()
        .collect();
    // Gift spesifik yang cocok menggantikan alert gift umum untuk gift itu.
    if ev.kind == "gift" && rules.iter().any(|r| r.trigger == "gift" && !r.gift_name.is_empty()) {
        rules.retain(|r| !(r.trigger == "gift" && r.gift_name.is_empty()));
    }
    rules.sort_by(|a, b| {
        b.priority
            .cmp(&a.priority)
            .then_with(|| (!b.gift_name.is_empty()).cmp(&!a.gift_name.is_empty()))
    });
    rules
}

fn rule_effect(rule: &Rule, ev: &Event, kind: &str, status: &str, value: &str, target: &str, amount: i64) -> Value {
    let mut e = effect(kind, status, value, target, amount);
    e["ruleId"] = json!(rule.id);
    e["ruleName"] = json!(rule.name);
    e["screen"] = json!(rule.screen);
    e["durationMs"] = json!(rule.duration_ms);
    e["fadeMs"] = json!(rule.fade_ms);
    e["volume"] = json!(rule.volume);
    e["user"] = json!(ev.user.as_ref().map(|u| u.unique_id.clone()).unwrap_or_default());
    e["nickname"] = json!(ev.user.as_ref().map(|u| u.nickname.clone()).unwrap_or_default());
    e["avatar"] = json!(ev.user.as_ref().map(|u| u.avatar.clone()).unwrap_or_default());
    e["giftName"] = json!(ev.gift_name);
    e["count"] = json!(ev.count.max(1));
    e["coins"] = json!(event_total_coins(ev));
    e
}

/// Placeholder penonton untuk RCON jadi satu token ASCII sempit: huruf,
/// angka, garis bawah, titik, strip. Spasi jadi garis bawah dan sisanya
/// dibuang, jadi nickname tidak bisa menambah argumen atau perintah.
fn rcon_token(raw: &str) -> String {
    let token: String = raw.chars().filter_map(|c| {
        if c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-') { Some(c) }
        else if c.is_whitespace() { Some('_') }
        else { None }
    }).take(32).collect();
    if token.trim_matches('_').is_empty() { "penonton".into() } else { token }
}

fn minecraft_template(s: &Inner, template: &str, ev: &Event) -> Result<String, String> {
    integrations::validate_rcon_command(template)?;
    if template.contains("{text}") || template.contains("{comment}") || template.contains("{args}") {
        return Err("perintah Minecraft tidak boleh memuat teks penonton".into());
    }
    let vars: Vec<(String, String)> = event_vars(s, ev, "").into_iter()
        .filter(|(k, _)| matches!(k.as_str(),
            "user" | "uniqueId" | "nickname" | "gift" | "giftname" | "count"
            | "repeatcount" | "eventCoins" | "coins" | "likes" | "viewers"
            | "points" | "level"))
        .map(|(k, v)| (k, rcon_token(&v))).collect();
    integrations::validate_rcon_command(&expand_variables(template, &vars))
}

fn run_actions(
    s: &mut Inner,
    rule: &Rule,
    actions: &[RuleAction],
    ev: &Event,
    effects: &mut Vec<Value>,
    external: &mut Vec<ExternalTask>,
) {
    for action in actions {
        let vars = event_vars(s, ev, "");
        let value = if action.kind == "minecraft" {
            action.value.clone()
        } else {
            expand_variables(&action.value, &vars)
        };
        let target = action.target.clone();
        let amount = action.amount;
        let done = |kind: &str, v: &str, t: &str| rule_effect(rule, ev, kind, "done", v, t, amount);
        match action.kind.as_str() {
            "alert" => effects.push(done("alert", if value.is_empty() { &ev.text } else { &value }, &target)),
            "media" => {
                let mut e = done("media", &value, &target);
                e["url"] = json!(format!("/media/{value}"));
                effects.push(e);
            }
            "sound" => {
                let sound = if value.is_empty() { "coin".to_string() } else { value.clone() };
                let mut e = done("sound", &sound, &target);
                if safe_sound_name(&sound).is_some() {
                    e["url"] = json!(format!("/sounds/{sound}"));
                }
                effects.push(e);
            }
            "tts" => {
                let mut e = rule_effect(rule, ev, "tts", "queued", &value, &target, amount);
                e["voice"] = json!(s.config.tts.voice);
                e["rate"] = json!(s.config.tts.rate);
                e["pitch"] = json!(s.config.tts.pitch);
                effects.push(e);
            }
            "goal" => {
                let name = if target.is_empty() { value.clone() } else { target.clone() };
                let delta = if amount == 0 { 1 } else { amount };
                let ok = s.config.goals.get(&name).is_some()
                    && set_goal_value(s, &name, goal_current(s, &name) + delta);
                effects.push(rule_effect(rule, ev, "goal", if ok { "done" } else { "error" }, &name, &name, delta));
            }
            "points" => {
                if let Some(user) = &ev.user {
                    add_points_reason(s, &user.unique_id, amount, &format!("rule {}", rule.name));
                }
                effects.push(done("points", &value, &target));
            }
            "wheel" => {
                // target atau value berisi id roda bernama; kosong berarti
                // roda lama wheelItems.
                let id = if target.is_empty() { value.clone() } else { target.clone() };
                if id.is_empty() {
                    let mut e = spin_wheel(s);
                    e["screen"] = json!(rule.screen);
                    e["durationMs"] = json!(rule.duration_ms);
                    e["ruleId"] = json!(rule.id);
                    effects.push(e);
                } else if spin_named_wheel(s, &id, ev, effects, external).is_none() {
                    effects.push(rule_effect(rule, ev, "wheel", "error", &id, &id, amount));
                }
            }
            "subathon" => {
                add_subathon_seconds(s, amount);
                effects.push(done("subathon", &value, &target));
            }
            "countdown" => {
                let seconds = if amount == 0 { s.config.countdown.duration_sec as i64 } else { amount };
                start_countdown(s, seconds, &value);
                effects.push(done("countdown", &value, &target));
            }
            "challenge" => {
                if !s.games.challenge.active {
                    s.games.challenge.active = true;
                    s.games.challenge.current = 0;
                    s.games.challenge.stage_index = 0;
                    s.games.challenge.completed_stages.clear();
                    s.games.challenge.last_reward.clear();
                }
                s.games.challenge.current = (s.games.challenge.current + if amount == 0 { 1 } else { amount }).max(0);
                effects.push(done("challenge", &value, &target));
                process_challenge_stages(s, ev, effects, external);
            }
            "likeathon" => {
                s.games.likeathon.active = true;
                s.games.likeathon.current =
                    (s.games.likeathon.current as i64 + amount).max(0) as u64;
                effects.push(done("likeathon", &value, &target));
            }
            "reply" => {
                let user = ev.user.as_ref().map(|u| u.unique_id.clone()).unwrap_or_default();
                add_reply(s, &user, &value);
                effects.push(done("reply", &value, &target));
            }
            // Keluar proses: status awal jujur queued, hasil disiarkan thread-nya.
            "webhook" => {
                let url = if target.is_empty() { value.clone() } else { target.clone() };
                let e = rule_effect(rule, ev, "webhook", "queued", &value, &url, amount);
                effects.push(e.clone());
                external.push(ExternalTask::Webhook {
                    url,
                    payload: json!({ "type": "event", "event": ev, "counters": s.counters, "rule": rule.name }),
                    effect: e,
                });
            }
            "obsScene" => {
                let name = if target.is_empty() { value.clone() } else { target.clone() };
                let e = rule_effect(rule, ev, "obsScene", "queued", &name, &name, amount);
                effects.push(e.clone());
                external.push(ExternalTask::ObsScene { name, effect: e });
            }
            "obsSource" => {
                // target adalah scene, value source, amount bukan nol berarti tampil.
                let e = rule_effect(rule, ev, "obsSource", "queued", &value, &target, amount);
                effects.push(e.clone());
                external.push(ExternalTask::ObsSource {
                    scene: target.clone(),
                    source: value.clone(),
                    visible: amount != 0,
                    auto_off_ms: if rule.auto_off { rule.duration_ms } else { 0 },
                    effect: e,
                });
            }
            "keystroke" => {
                let e = rule_effect(rule, ev, "keystroke", "queued", &value, &target, amount);
                effects.push(e.clone());
                external.push(ExternalTask::Keystroke {
                    keys: value.split(',').map(|k| k.trim().to_string()).filter(|k| !k.is_empty()).collect(),
                    delay_ms: if amount > 0 { amount as u64 } else { 80 },
                    effect: e,
                });
            }
            "minecraft" => {
                match minecraft_template(s, &value, ev) {
                    Ok(command) => {
                        let e = rule_effect(rule, ev, "minecraft", "queued", &command, &target, amount);
                        effects.push(e.clone());
                        external.push(ExternalTask::Minecraft { command, effect: e });
                    }
                    Err(message) => {
                        let mut e = rule_effect(rule, ev, "minecraft", "error", &value, &target, amount);
                        e["error"] = json!(message);
                        effects.push(e);
                    }
                }
            }
            "streamerbot" => {
                let e = rule_effect(rule, ev, "streamerbot", "queued", &value, &target, amount);
                effects.push(e.clone());
                let args = serde_json::from_str::<Value>(&target)
                    .unwrap_or_else(|_| json!({ "event": ev, "rule": rule.name }));
                external.push(ExternalTask::Streamerbot { name: value.clone(), args, effect: e });
            }
            "voicemod" => {
                // target adalah aksi Voicemod bila diisi, value nilainya.
                let (act, val) = if target.is_empty() {
                    (value.clone(), String::new())
                } else {
                    (target.clone(), value.clone())
                };
                let e = rule_effect(rule, ev, "voicemod", "queued", &val, &act, amount);
                effects.push(e.clone());
                external.push(ExternalTask::Voicemod { action: act, value: val, effect: e });
            }
            _ => {}
        }
    }
}

fn run_rule(s: &mut Inner, rule: &Rule, ev: &Event, effects: &mut Vec<Value>, external: &mut Vec<ExternalTask>) -> bool {
    let global_key = format!("rule:{}|global", rule.id);
    let user_key = format!(
        "rule:{}|{}",
        rule.id,
        ev.user.as_ref().map(|u| viewer_key(&u.unique_id)).unwrap_or_else(|| "anon".into())
    );
    if !cooldown_ready(s.rule_cooldowns.get(&global_key).copied(), ev.time, rule.cooldown_global_sec * 1000)
        || !cooldown_ready(s.rule_cooldowns.get(&user_key).copied(), ev.time, rule.cooldown_user_sec * 1000)
    {
        return false;
    }
    s.rule_cooldowns.insert(global_key, ev.time);
    s.rule_cooldowns.insert(user_key, ev.time);
    let mut groups: Vec<Vec<RuleAction>> = Vec::new();
    if !rule.actions.is_empty() {
        groups.push(rule.actions.clone());
    }
    for id in &rule.action_ids {
        if let Some(preset) = s.config.actions.iter().find(|a| &a.id == id) {
            groups.push(preset.actions.clone());
        }
    }
    if rule.random_action && groups.len() > 1 {
        let mut rng = Rng::seeded(ev.time ^ ev.id.wrapping_mul(31) ^ rule.id.len() as u64);
        let index = rng.below(groups.len() as u64) as usize;
        groups = vec![groups.swap_remove(index)];
    }
    for group in &groups {
        run_actions(s, rule, group, ev, effects, external);
    }
    true
}

fn run_rules(s: &mut Inner, rules: Vec<Rule>, ev: &Event, effects: &mut Vec<Value>, external: &mut Vec<ExternalTask>) {
    for rule in &rules {
        if run_rule(s, rule, ev, effects, external) && rule.stop_after {
            break;
        }
    }
}

fn process_goal_completions(s: &mut Inner, ev: &Event, effects: &mut Vec<Value>, external: &mut Vec<ExternalTask>) {
    let completed: Vec<&str> = GOAL_NAMES
        .iter()
        .copied()
        .filter(|name| {
            s.config.goals.get(name).map(|g| g.enabled && goal_current(s, name) >= g.target as i64).unwrap_or(false)
                && !s.completed_goals.contains(*name)
        })
        .collect();
    for name in completed {
        s.completed_goals.insert(name.to_string());
        let (title, on_complete) = s
            .config
            .goals
            .get(name)
            .map(|g| (g.title.clone(), g.on_complete.clone()))
            .unwrap_or_default();
        let mut e = effect("goal", "completed", &title, name, goal_current(s, name));
        e["goal"] = json!(name);
        effects.push(e);
        if s.config.poll_mode && name.starts_with("custom") {
            for custom in ["custom1", "custom2", "custom3"] {
                if let Some(goal) = s.config.goals.get_mut(custom) {
                    goal.value = 0;
                    for v in &mut goal.poll_votes { *v = 0; }
                }
                s.completed_goals.remove(custom);
            }
            s.config_dirty = true;
        } else {
            match on_complete.as_str() {
                "hide" => {
                    if let Some(goal) = s.config.goals.get_mut(name) { goal.enabled = false; }
                    s.config_dirty = true;
                }
                // increase menaikkan target setengahnya, double menggandakan,
                // diulang sampai target di atas nilai sekarang.
                "increase" | "double" => {
                    let current = goal_current(s, name);
                    if let Some(goal) = s.config.goals.get_mut(name) {
                        while (goal.target as i64) <= current && goal.target < 1_000_000_000 {
                            goal.target = if on_complete == "double" {
                                goal.target.saturating_mul(2)
                            } else {
                                goal.target + (goal.target / 2).max(1)
                            }
                            .min(1_000_000_000);
                        }
                    }
                    s.config_dirty = true;
                    s.completed_goals.remove(name);
                }
                _ => {}
            }
        }
        if s.config.alerts_enabled {
            let rules: Vec<Rule> = s.config.rules.iter()
                .filter(|r| r.enabled && r.trigger == "goal"
                    && (r.keyword.is_empty() || r.keyword.eq_ignore_ascii_case(name) || title.to_ascii_lowercase().contains(&r.keyword.to_ascii_lowercase())))
                .cloned().collect();
            run_rules(s, rules, ev, effects, external);
        }
    }
}

fn process_timer_zero(s: &mut Inner, ev: &Event, effects: &mut Vec<Value>, external: &mut Vec<ExternalTask>) {
    for which in std::mem::take(&mut s.timer_zero_pending) {
        effects.push(effect("timer", "zero", &which, &which, 0));
        if s.config.alerts_enabled {
            let rules: Vec<Rule> = s.config.rules.iter()
                .filter(|r| r.enabled && r.trigger == "timer"
                    && (r.keyword.is_empty() || r.keyword.eq_ignore_ascii_case(&which)))
                .cloned().collect();
            run_rules(s, rules, ev, effects, external);
        }
    }
}

// ---------- App ----------

pub struct App {
    inner: Mutex<Inner>,
    clients: Mutex<Vec<(String, Sender<String>)>>,
    config_path: PathBuf,
    data_path: PathBuf,
    sounds_dir: PathBuf,
    media_dir: PathBuf,
    euler_key: Option<String>,
    integrations: integrations::Integrations,
    weak: Weak<App>,
}

fn write_json<T: Serialize>(path: &Path, value: &T) {
    match serde_json::to_string_pretty(value) {
        Ok(raw) => {
            if let Some(parent) = path.parent() {
                if !parent.as_os_str().is_empty() {
                    let _ = std::fs::create_dir_all(parent);
                }
            }
            if let Err(e) = std::fs::write(path, raw + "\n") {
                eprintln!("gagal simpan {}: {e}", path.display());
            }
        }
        Err(e) => eprintln!("gagal serialisasi {}: {e}", path.display()),
    }
}

fn take_dirty(s: &mut Inner, force: bool) -> (Option<Config>, Option<PersistentData>) {
    let config = s.config_dirty.then(|| {
        s.config_dirty = false;
        s.config.clone()
    });
    let now = now_ms();
    // Data penonton disimpan paling sering tiap dua detik dari aliran event,
    // dan langsung untuk kontrol manual.
    let data = (s.data_dirty && (force || now.saturating_sub(s.last_data_save) >= 2000)).then(|| {
        s.data_dirty = false;
        s.last_data_save = now;
        s.data.clone()
    });
    (config, data)
}

fn sorted_viewers(s: &Inner, limit: usize) -> Vec<Viewer> {
    let mut viewers: Vec<Viewer> = s.data.viewers.values().cloned().collect();
    viewers.sort_by(|a, b| b.points.cmp(&a.points).then_with(|| b.coins.cmp(&a.coins)));
    viewers.truncate(limit);
    viewers
}

impl App {
    fn new(config_path: PathBuf) -> Arc<Self> {
        let config = std::fs::read_to_string(&config_path)
            .ok()
            .and_then(|raw| serde_json::from_str::<Config>(&raw).ok())
            .map(Config::sanitized)
            .unwrap_or_default();
        let data_path = std::env::var("UNICTOCLITE_DATA")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("unictoclite-data.json"));
        let mut data: PersistentData = std::fs::read_to_string(&data_path)
            .ok()
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_default();
        data.sessions.truncate(100);
        for session in &mut data.sessions {
            if session.ended_at.is_none() {
                session.ended_at = Some(now_ms());
            }
        }
        let euler_key = std::env::var("EULER_API_KEY").ok().filter(|k| !k.trim().is_empty());
        let sounds_dir = std::env::var("UNICTOCLITE_SOUNDS").map(PathBuf::from).unwrap_or_else(|_| PathBuf::from("sounds"));
        let media_dir = std::env::var("UNICTOCLITE_MEDIA").map(PathBuf::from).unwrap_or_else(|_| PathBuf::from("media"));
        Arc::new_cyclic(|weak| Self {
            inner: Mutex::new(Inner::new(config, data)),
            clients: Mutex::new(Vec::new()),
            config_path,
            data_path,
            sounds_dir,
            media_dir,
            euler_key,
            // Dipanggil saat startup, sebelum koneksi Euler mana pun:
            // memasang crypto provider ring untuk rustls.
            integrations: integrations::Integrations::new(),
            weak: weak.clone(),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn persist(&self, dirty: (Option<Config>, Option<PersistentData>)) {
        if let Some(config) = &dirty.0 {
            write_json(&self.config_path, config);
        }
        if let Some(data) = &dirty.1 {
            write_json(&self.data_path, data);
        }
    }

    fn save_config(&self, config: &Config) {
        write_json(&self.config_path, config);
    }

    fn broadcast(&self, msg: &Value) {
        let line = msg.to_string();
        if let Ok(mut clients) = self.clients.lock() {
            clients.retain(|(_, c)| c.send(line.clone()).is_ok());
        }
    }

    /// Efek di luar event live (manual, timer nol, goal) disiarkan sebagai
    /// event sistem supaya dashboard dan overlay memakai jalur effects yang sama.
    fn broadcast_effects(&self, effects: Vec<Value>, text: &str) {
        if effects.is_empty() { return; }
        let message = {
            let mut s = self.lock();
            let ev = Event {
                id: s.next_id, time: now_ms(), kind: "system".into(), user: None,
                text: truncate_text(text, 200), gift_name: String::new(),
                coins: 0, count: 0, total: None,
            };
            s.next_id += 1;
            json!({
                "type": "event", "event": ev, "counters": s.counters,
                "command": Value::Null, "trigger": Value::Null, "effects": effects,
                "games": s.games, "countdown": s.countdown, "viewer": Value::Null,
            })
        };
        self.broadcast(&message);
    }

    fn broadcast_state(&self) {
        self.broadcast(&json!({ "type": "snapshot", "data": self.snapshot() }));
    }

    fn files_list(&self, dir: &Path, prefix: &str, media: bool) -> Vec<Value> {
        let mut out = Vec::new();
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                let safe = if media { safe_media_name(&name) } else { safe_sound_name(&name) };
                if safe.is_some() {
                    let size = entry.metadata().map(|m| m.len()).unwrap_or(0);
                    out.push(json!({ "name": name, "url": format!("{prefix}/{name}"), "size": size }));
                }
            }
        }
        out.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        out
    }

    fn snapshot(&self) -> Value {
        let integrations = self.integrations.status();
        let sounds = self.files_list(&self.sounds_dir, "/sounds", false);
        let media = self.files_list(&self.media_dir, "/media", true);
        let screen_clients: Vec<String> = self
            .clients
            .lock()
            .map(|c| c.iter().map(|(name, _)| name.clone()).collect())
            .unwrap_or_default();
        let mut s = self.lock();
        refresh_timers(&mut s, now_ms());
        let mut goal_values = serde_json::Map::new();
        let mut goal_remaining = serde_json::Map::new();
        for name in GOAL_NAMES {
            let current = goal_current(&s, name);
            goal_values.insert(name.to_string(), json!(current));
            let target = s.config.goals.get(name).map(|g| g.target as i64).unwrap_or(0);
            goal_remaining.insert(name.to_string(), json!((target - current).max(0)));
        }
        let mut top_gifters: Vec<SessionViewer> = s.session_viewers.values().filter(|v| v.coins > 0).cloned().collect();
        top_gifters.sort_by(|a, b| b.coins.cmp(&a.coins));
        top_gifters.truncate(20);
        let mut top_likers: Vec<SessionViewer> = s.session_viewers.values().filter(|v| v.likes > 0).cloned().collect();
        top_likers.sort_by(|a, b| b.likes.cmp(&a.likes));
        top_likers.truncate(20);
        let top_streak = s.gift_feed.iter().max_by_key(|x| x.streak).cloned();
        let gift_counters: Vec<Value> = s.config.gift_counters.iter().map(|g| json!({
            "giftName": g.gift_name, "title": g.title, "target": g.target,
            "current": s.gift_counter_values.get(&g.gift_name.to_ascii_lowercase()).copied().unwrap_or(0),
        })).collect();
        let screens: Vec<Value> = s.config.screens.iter().map(|name| {
            let count = screen_clients.iter().filter(|c| *c == name).count();
            json!({ "name": name, "online": count > 0, "clients": count, "url": format!("/overlay/alerts?screen={name}") })
        }).collect();
        let ledger_tail: Vec<LedgerEntry> = s.data.ledger.iter().rev().take(200).cloned().collect();
        json!({
            "status": s.status,
            "statusMessage": s.status_message,
            "username": s.username,
            "simulate": s.simulate,
            "liveConfigured": self.euler_key.is_some(),
            "startedAt": s.started_at,
            "counters": s.counters,
            "events": s.events,
            "lastEvents": s.events,
            "config": s.config,
            "goalValues": goal_values,
            "goalRemaining": goal_remaining,
            "viewers": sorted_viewers(&s, 100),
            "leaderboard": sorted_viewers(&s, 50),
            "games": s.games,
            "countdown": s.countdown,
            "replies": s.data.replies,
            "ttsLog": s.data.tts_log,
            "songQueue": s.data.song_queue,
            "sessions": s.data.sessions,
            "ledger": ledger_tail,
            "giftFeed": s.gift_feed,
            "giftCounters": gift_counters,
            "topGifters": top_gifters,
            "topLikers": top_likers,
            "topStreak": top_streak,
            "lastLiker": s.last_liker,
            "lastGifter": s.last_gifter,
            "lastFollower": s.last_follower,
            "sounds": sounds,
            "media": media,
            "screens": screens,
            "profiles": { "active": s.data.active_profile, "names": s.data.profiles.keys().collect::<Vec<_>>() },
            "integrations": integrations,
            "platform": { "os": std::env::consts::OS, "keystrokeAvailable": cfg!(windows) },
            "stats": {
                "peakViewers": s.counters.peak_viewers,
                "pointsEarned": s.counters.points_earned,
                "subs": s.counters.subs,
                "uniqueViewers": s.data.viewers.len(),
                "sessionViewers": s.session_viewers.len(),
                "sessions": s.data.sessions.len(),
            },
        })
    }

    pub fn set_status(&self, status: &str, message: &str) {
        let data = {
            let mut s = self.lock();
            s.status = status.into();
            s.status_message = message.into();
            json!({
                "status": s.status,
                "statusMessage": s.status_message,
                "username": s.username,
                "simulate": s.simulate,
                "liveConfigured": self.euler_key.is_some(),
                "startedAt": s.started_at,
            })
        };
        self.broadcast(&json!({ "type": "status", "data": data }));
    }

    pub fn is_current(&self, generation: u64) -> bool {
        self.lock().generation == generation
    }

    pub fn emit(&self, input: EventInput) -> Event {
        match self.emit_inner(None, input) {
            Some(ev) => ev,
            None => Event {
                id: 0, time: now_ms(), kind: "system".into(), user: None, text: String::new(),
                gift_name: String::new(), coins: 0, count: 0, total: None,
            },
        }
    }

    pub fn emit_if(&self, generation: u64, input: EventInput) -> Option<Event> {
        self.emit_inner(Some(generation), input)
    }

    fn emit_inner(&self, generation: Option<u64>, input: EventInput) -> Option<Event> {
        let (ev, message, dirty, external) = {
            let mut s = self.lock();
            if let Some(g) = generation {
                if s.generation != g {
                    return None;
                }
            }
            let user = input.user.map(|u| User {
                unique_id: truncate_text(u.unique_id.trim().trim_start_matches('@'), 64),
                nickname: truncate_text(&u.nickname, 80),
                avatar: if valid_http_url(&u.avatar) { u.avatar } else { String::new() },
                moderator: u.moderator,
                subscriber: u.subscriber,
                follower: u.follower,
            });
            let ev = Event {
                id: s.next_id,
                time: now_ms(),
                kind: input.kind.to_string(),
                user,
                text: truncate_text(&input.text, 500),
                gift_name: truncate_text(&input.gift_name, 80),
                coins: input.coins.min(1_000_000_000),
                count: input.count.min(1_000_000),
                total: input.total,
            };
            s.next_id += 1;
            let first_activity = ev.user.as_ref()
                .map(|u| s.session_seen.insert(viewer_key(&u.unique_id)))
                .unwrap_or(false);
            s.counters.apply(&ev);
            let earned = update_viewer(&mut s, &ev);
            s.counters.points_earned = s.counters.points_earned.saturating_add(earned);
            update_session_data(&mut s, &ev);
            apply_to_session(&mut s, &ev, earned);
            let mut effects: Vec<Value> = Vec::new();
            let mut external: Vec<ExternalTask> = Vec::new();
            apply_games_event(&mut s, &ev, &mut effects, &mut external);
            process_timer_zero(&mut s, &ev, &mut effects, &mut external);
            let command = if ev.kind == "chat" {
                process_command(&mut s, &ev, &mut effects, &mut external)
            } else {
                None
            };
            let trigger = (ev.kind == "gift")
                .then(|| s.config.gift_triggers.iter()
                    .find(|t| t.gift_name.eq_ignore_ascii_case(&ev.gift_name)).cloned())
                .flatten();
            let rules = select_rules(&s, &ev, command.as_ref(), first_activity);
            run_rules(&mut s, rules, &ev, &mut effects, &mut external);
            process_wheels(&mut s, &ev, command.as_ref(), &mut effects, &mut external);
            if let Some(e) = tts_effect(&mut s, &ev) {
                if !effects.iter().any(|x| x["kind"] == "tts") {
                    effects.push(e);
                }
            }
            // Bunyi bawaan v1, kecuali rule sudah memberi bunyi sendiri.
            if s.config.alerts.sound_enabled && s.config.alerts_enabled
                && matches!(ev.kind.as_str(), "gift" | "follow" | "subscribe")
                && !effects.iter().any(|x| x["kind"] == "sound")
            {
                let sound = trigger.as_ref().map(|t| t.sound.clone())
                    .unwrap_or_else(|| if ev.kind == "gift" { "coin".into() } else { "pop".into() });
                let mut e = effect("sound", "done", &sound, "", 0);
                if safe_sound_name(&sound).is_some() {
                    e["url"] = json!(format!("/sounds/{sound}"));
                }
                effects.push(e);
            }
            process_goal_completions(&mut s, &ev, &mut effects, &mut external);
            for url in s.config.webhooks.clone() {
                let e = effect("webhook", "queued", "", &url, 0);
                effects.push(e.clone());
                external.push(ExternalTask::Webhook {
                    url,
                    payload: json!({ "type": "event", "event": ev, "counters": s.counters }),
                    effect: e,
                });
            }
            push_capped(&mut s.events, ev.clone(), MAX_EVENTS);
            refresh_timers(&mut s, ev.time);
            let viewer = viewer_of(&s, &ev).cloned();
            let message = json!({
                "type": "event", "event": ev, "counters": s.counters,
                "command": command, "trigger": trigger, "effects": effects,
                "games": s.games, "countdown": s.countdown, "viewer": viewer,
            });
            let dirty = take_dirty(&mut s, false);
            (ev, message, dirty, external)
        };
        self.broadcast(&message);
        self.persist(dirty);
        self.spawn_external(external);
        Some(ev)
    }

    fn system(&self, text: &str) {
        self.emit(EventInput { kind: "system", text: text.into(), ..Default::default() });
    }

    fn spawn_external(&self, tasks: Vec<ExternalTask>) {
        for task in tasks {
            let Some(app) = self.weak.upgrade() else { return };
            std::thread::spawn(move || app.run_external(task));
        }
    }

    fn run_external(&self, task: ExternalTask) {
        let (mut effect, result) = match task {
            ExternalTask::Webhook { url, payload, effect } => {
                (effect, integrations::send_webhook(&url, &payload))
            }
            ExternalTask::ObsScene { name, effect } => (effect, self.integrations.obs_scene(&name)),
            ExternalTask::ObsSource { scene, source, visible, auto_off_ms, effect } => {
                let result = self.integrations.obs_source(&scene, &source, visible);
                if result.is_ok() && visible && auto_off_ms > 0 {
                    std::thread::sleep(Duration::from_millis(auto_off_ms));
                    let _ = self.integrations.obs_source(&scene, &source, false);
                }
                (effect, result)
            }
            ExternalTask::Keystroke { keys, delay_ms, effect } => {
                (effect, run_key_sequence(&keys, delay_ms))
            }
            ExternalTask::Minecraft { command, effect } => {
                (effect, self.integrations.minecraft_command(&command))
            }
            ExternalTask::Streamerbot { name, args, effect } => {
                (effect, self.integrations.streamerbot_action(&name, &args))
            }
            ExternalTask::Voicemod { action, value, effect } => {
                (effect, self.integrations.voicemod_action(&action, &value))
            }
            ExternalTask::SpotifyRequest { id, query } => {
                self.try_spotify_request(id, &query);
                return;
            }
        };
        match result {
            Ok(value) => {
                effect["status"] = json!("done");
                effect["result"] = value;
            }
            Err(message) => {
                effect["status"] = json!("error");
                effect["error"] = json!(message);
            }
        }
        self.broadcast(&json!({ "type": "effect", "effect": effect }));
    }

    fn try_spotify_request(&self, id: u64, query: &str) {
        // Belum terhubung berarti antrean lokal tetap local, bukan error palsu.
        let Ok(found) = self.integrations.spotify_search(query) else { return };
        let Some((uri, title, artist)) = extract_track(&found) else { return };
        let queued = self.integrations.spotify_queue(&uri).is_ok();
        let dirty = {
            let mut s = self.lock();
            if let Some(song) = s.data.song_queue.iter_mut().find(|x| x.id == id) {
                song.uri = uri;
                song.title = title;
                song.artist = artist;
                song.status = if queued { "queued".into() } else { "queue_error".into() };
                s.data_dirty = true;
            }
            take_dirty(&mut s, true)
        };
        self.persist(dirty);
        self.broadcast_state();
    }

    /// Detak satu detik: action timer nol, peluruhan likeathon, poin per menit.
    fn tick(&self) {
        let (effects, external, dirty, changed) = {
            let mut s = self.lock();
            let now = now_ms();
            refresh_timers(&mut s, now);
            let mut effects = Vec::new();
            let mut external = Vec::new();
            let had_zero = !s.timer_zero_pending.is_empty();
            if had_zero {
                let ev = Event {
                    id: 0, time: now, kind: "system".into(), user: None,
                    text: "Timer mencapai nol".into(), gift_name: String::new(),
                    coins: 0, count: 0, total: None,
                };
                process_timer_zero(&mut s, &ev, &mut effects, &mut external);
            }
            let mut changed = had_zero;
            if s.config.points.per_minute > 0 && s.current_session_id.is_some() {
                if s.last_minute_points == 0 {
                    s.last_minute_points = now;
                } else if now.saturating_sub(s.last_minute_points) >= 60_000 {
                    s.last_minute_points = now;
                    let amount = s.config.points.per_minute as i64;
                    let active: Vec<String> = s.session_seen.iter()
                        .filter(|key| s.data.viewers.get(*key)
                            .map(|v| now.saturating_sub(v.last_seen) <= 300_000).unwrap_or(false))
                        .cloned().collect();
                    for key in active {
                        add_points_reason(&mut s, &key, amount, "poin per menit");
                    }
                    changed = true;
                }
            }
            let dirty = take_dirty(&mut s, changed);
            (effects, external, dirty, changed)
        };
        self.persist(dirty);
        if changed {
            if !effects.is_empty() {
                self.broadcast_effects(effects, "Timer mencapai nol");
            }
            self.broadcast_state();
        }
        self.spawn_external(external);
    }
}

fn run_key_sequence(keys: &[String], delay_ms: u64) -> Result<Value, String> {
    for (i, key) in keys.iter().enumerate() {
        integrations::keystroke(key)?;
        if i + 1 < keys.len() && delay_ms > 0 {
            std::thread::sleep(Duration::from_millis(delay_ms.min(5000)));
        }
    }
    Ok(json!({ "ok": true, "keys": keys, "keyDelayMs": delay_ms.min(5000) }))
}

fn extract_track(value: &Value) -> Option<(String, String, String)> {
    match value {
        Value::Object(map) => {
            if let Some(uri) = map.get("uri").and_then(Value::as_str).filter(|u| u.starts_with("spotify:track:")) {
                let title = map.get("name").or_else(|| map.get("title")).and_then(Value::as_str).unwrap_or("").to_string();
                let artist = map.get("artist").and_then(Value::as_str).map(String::from)
                    .or_else(|| map.get("artists").and_then(Value::as_array)
                        .and_then(|a| a.first()).and_then(|a| a.get("name")).and_then(Value::as_str).map(String::from))
                    .unwrap_or_default();
                return Some((uri.to_string(), truncate_text(&title, 200), truncate_text(&artist, 200)));
            }
            map.values().find_map(extract_track)
        }
        Value::Array(items) => items.iter().find_map(extract_track),
        _ => None,
    }
}

// ---------- Simulator dan event tes ----------

// xorshift kecil: cukup untuk event palsu dan wheel, tidak perlu crate rand.
struct Rng(u64);
impl Rng {
    fn new() -> Self {
        Self::seeded(now_ms())
    }
    fn seeded(seed: u64) -> Self {
        Self(seed ^ 0x9E37_79B9_7F4A_7C15 | 1)
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len() as u64) as usize]
    }
}

const SIM_USERS: &[&str] = &[
    "budi_gaming", "siti_mlbb", "rizky.ff", "dewa_kipas", "nopalGaming", "arya_pratama",
    "dimas_savage", "putri_live", "eko_win", "fajar_mabar", "rina_cute", "aldi_pro",
    "sari_melati", "joko_sniper",
];
const SIM_CHATS: &[&str] = &[
    "GG bang!", "mantap mainnya", "spill build dong", "kapan mabar bang?",
    "salam dari Banjarmasin", "first!", "GG WP", "gas push rank", "info hero meta dong",
    "nice play!", "bang udah makan belum?", "timnya kompak banget", "ayo semangat bang",
    "!social", "!discord", "!donasi", "!points", "!level", "!uptime",
];
const SIM_GIFTS: &[(&str, u64)] = &[
    ("Rose", 1), ("TikTok", 1), ("GG", 10), ("Finger Heart", 5), ("Ice Cream Cone", 1),
    ("Cap", 99), ("Perfume", 20), ("Doughnut", 30),
];

fn sim_user(rng: &mut Rng) -> Option<User> {
    let name = rng.pick(SIM_USERS).to_string();
    Some(User { unique_id: name.clone(), nickname: name, ..User::default() })
}

fn body_str<'a>(body: &'a Value, key: &str) -> Option<&'a str> {
    body.get(key).and_then(Value::as_str)
}
fn body_i64(body: &Value, key: &str) -> Option<i64> {
    let v = body.get(key)?;
    v.as_i64()
        .or_else(|| v.as_f64().map(|n| n as i64))
        .or_else(|| v.as_str().and_then(|s| s.trim().parse().ok()))
}
fn body_u64(body: &Value, key: &str) -> Option<u64> {
    body_i64(body, key).and_then(|n| u64::try_from(n).ok())
}

fn test_event(app: &App, kind: &str, body: &Value) -> Option<EventInput> {
    let mut rng = Rng::new();
    let mut user = body_str(body, "user")
        .or_else(|| body_str(body, "uniqueId"))
        .map(|n| Some(User {
            unique_id: n.into(),
            nickname: body_str(body, "nickname").unwrap_or(n).into(),
            ..User::default()
        }))
        .unwrap_or_else(|| sim_user(&mut rng));
    if let Some(u) = &mut user {
        u.moderator = body.get("moderator").and_then(Value::as_bool).unwrap_or(false);
        u.subscriber = body.get("subscriber").and_then(Value::as_bool).unwrap_or(kind == "subscribe");
        u.follower = body.get("follower").and_then(Value::as_bool).unwrap_or(false);
    }
    let input = match kind {
        "chat" => EventInput {
            kind: "chat",
            user,
            text: body_str(body, "text").map(String::from)
                .unwrap_or_else(|| rng.pick(SIM_CHATS).to_string()),
            ..Default::default()
        },
        "gift" => {
            let (name, coins) = *rng.pick(SIM_GIFTS);
            EventInput {
                kind: "gift",
                user,
                gift_name: body_str(body, "giftName").map(String::from).unwrap_or_else(|| name.to_string()),
                coins: body_u64(body, "coins").unwrap_or(coins),
                count: body_u64(body, "count").unwrap_or(1).clamp(1, 999),
                ..Default::default()
            }
        }
        "follow" => EventInput { kind: "follow", user, ..Default::default() },
        "share" => EventInput { kind: "share", user, ..Default::default() },
        "member" => EventInput { kind: "member", user, ..Default::default() },
        "subscribe" => EventInput { kind: "subscribe", user, ..Default::default() },
        "like" => EventInput {
            kind: "like",
            user,
            count: body_u64(body, "count").unwrap_or(15).clamp(1, 100_000),
            ..Default::default()
        },
        "roomUser" => {
            let current = app.lock().counters.viewers;
            let total = body_u64(body, "total")
                .unwrap_or_else(|| if current == 0 { 128 } else { current + 7 });
            EventInput { kind: "roomUser", total: Some(total), ..Default::default() }
        }
        "system" => EventInput {
            kind: "system",
            text: body_str(body, "text").unwrap_or("Event tes sistem.").into(),
            ..Default::default()
        },
        _ => return None,
    };
    Some(input)
}

fn start_simulator(app: &Arc<App>) {
    let (generation, dirty) = {
        let mut s = app.lock();
        if s.simulate {
            return;
        }
        s.generation += 1;
        s.sim_generation += 1;
        s.simulate = true;
        s.started_at = Some(now_ms());
        if s.username.is_empty() {
            s.username = "simulasi".into();
        }
        let username = s.username.clone();
        start_session(&mut s, &username);
        (s.sim_generation, take_dirty(&mut s, true))
    };
    app.persist(dirty);
    app.set_status("connected", "");
    app.system("Mode SIMULASI aktif: event di bawah ini palsu, untuk demo.");
    let app = Arc::clone(app);
    std::thread::spawn(move || {
        let mut rng = Rng::new();
        let mut viewers = 120 + rng.below(80);
        loop {
            std::thread::sleep(Duration::from_millis(900 + rng.below(2600)));
            {
                let s = app.lock();
                if !s.simulate || s.sim_generation != generation {
                    return;
                }
            }
            let kind = match rng.below(100) {
                0..=39 => "chat",
                40..=55 => "like",
                56..=71 => "gift",
                72..=79 => "follow",
                80..=85 => "share",
                86..=90 => "member",
                91..=93 => "subscribe",
                _ => "roomUser",
            };
            if kind == "roomUser" {
                viewers = viewers.saturating_add(rng.below(15)).saturating_sub(6).max(10);
                app.emit(EventInput { kind: "roomUser", total: Some(viewers), ..Default::default() });
            } else if let Some(input) = test_event(&app, kind, &Value::Null) {
                app.emit(input);
            }
        }
    });
}

fn stop_simulator(app: &App) {
    let dirty = {
        let mut s = app.lock();
        if s.simulate {
            s.simulate = false;
            s.sim_generation += 1;
            end_session(&mut s);
        }
        take_dirty(&mut s, true)
    };
    app.persist(dirty);
}

// ---------- HTTP ----------

struct Request {
    method: String,
    path: String,
    query: HashMap<String, String>,
    host: String,
    origin: String,
    private_network: bool,
    body: Vec<u8>,
    too_large: bool,
}

fn percent_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => { out.push(b' '); i += 1; }
            b'%' if i + 2 < bytes.len() => {
                match std::str::from_utf8(&bytes[i + 1..i + 3]).ok().and_then(|h| u8::from_str_radix(h, 16).ok()) {
                    Some(byte) => { out.push(byte); i += 3; }
                    None => { out.push(bytes[i]); i += 1; }
                }
            }
            byte => { out.push(byte); i += 1; }
        }
    }
    String::from_utf8_lossy(&out).to_string()
}

fn parse_query(raw: &str) -> HashMap<String, String> {
    raw.split('&')
        .filter(|p| !p.is_empty())
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            let key = percent_decode(key);
            (!key.is_empty()).then(|| (key, percent_decode(value)))
        })
        .take(64)
        .collect()
}

fn read_request(stream: &mut TcpStream) -> Option<Request> {
    stream.set_read_timeout(Some(Duration::from_secs(30))).ok()?;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 16384];
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        if buf.len() > 16 * 1024 {
            return None;
        }
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head.lines();
    let mut first = lines.next()?.split_whitespace();
    let method = first.next()?.to_string();
    let target = first.next()?.to_string();
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (path.to_string(), parse_query(query)),
        None => (target, HashMap::new()),
    };
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
        .collect();
    let header = |name: &str| headers.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone());
    let content_length = header("content-length").and_then(|v| v.parse::<usize>().ok()).unwrap_or(0);
    let limit = if method == "POST" && path == "/api/sounds" {
        MAX_SOUND_BODY
    } else if method == "POST" && path == "/api/media" {
        MAX_MEDIA_BODY
    } else if path.starts_with("/api/config") || path.starts_with("/api/profiles") {
        MAX_CONFIG_BODY
    } else {
        MAX_BODY
    };
    if content_length > limit {
        return Some(Request {
            method, path, query, host: header("host").unwrap_or_default(),
            origin: header("origin").unwrap_or_default(),
            private_network: header("access-control-request-private-network").as_deref() == Some("true"),
            body: Vec::new(), too_large: true,
        });
    }
    let mut body = buf[header_end..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut chunk).ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(content_length);
    Some(Request {
        method, path, query, host: header("host").unwrap_or_default(),
        origin: header("origin").unwrap_or_default(),
        private_network: header("access-control-request-private-network").as_deref() == Some("true"),
        body, too_large: false,
    })
}

thread_local! {
    /// Origin CORS yang sudah lolos untuk koneksi ini. Satu thread per
    /// koneksi, dan hanya pernah diisi untuk /api/control.
    static CORS_ORIGIN: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

/// Origin yang boleh memanggil /api/control dari browser: loopback saja,
/// plus daftar persis dari UNICTOCLITE_CONTROL_ORIGINS bila plugin lokal punya
/// origin lain. Situs acak dan origin null tidak lolos secara default,
/// jadi halaman web lain tidak bisa menekan tombol atau mengganti scene.
fn control_origin_allowed(origin: &str) -> bool {
    if std::env::var("UNICTOCLITE_CONTROL_ORIGINS")
        .map(|list| list.split(',').map(str::trim).any(|item| item == origin))
        .unwrap_or(false)
    {
        return true;
    }
    let Some(rest) = origin.strip_prefix("http://").or_else(|| origin.strip_prefix("https://")) else {
        return false;
    };
    if rest.contains(['/', '?', '#', '@']) {
        return false;
    }
    let (host, port) = if let Some(end) = rest.find(']') {
        (&rest[..=end], rest[end + 1..].strip_prefix(':'))
    } else {
        match rest.rsplit_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (rest, None),
        }
    };
    matches!(host, "localhost" | "127.0.0.1" | "[::1]")
        && port.map(|p| !p.is_empty() && p.chars().all(|c| c.is_ascii_digit())).unwrap_or(true)
}

fn respond_bytes(stream: &mut TcpStream, status: u16, content_type: &str, body: &[u8]) {
    let reason = match status {
        200 => "OK",
        302 => "Found",
        204 => "No Content",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        413 => "Payload Too Large",
        502 => "Bad Gateway",
        _ => "Error",
    };
    let cors = CORS_ORIGIN.with(|origin| {
        origin.borrow().as_ref().map(|origin| {
            format!(
                "Access-Control-Allow-Origin: {origin}\r\nVary: Origin\r\nAccess-Control-Allow-Methods: POST, OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type\r\nAccess-Control-Max-Age: 600\r\n"
            )
        }).unwrap_or_default()
    });
    let _ = write!(
        stream,
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\n{cors}Connection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(body);
}

fn respond(stream: &mut TcpStream, status: u16, content_type: &str, body: &str) {
    respond_bytes(stream, status, content_type, body.as_bytes());
}

fn respond_json(stream: &mut TcpStream, status: u16, value: &Value) {
    respond(stream, status, "application/json; charset=utf-8", &value.to_string());
}

fn error(stream: &mut TcpStream, status: u16, message: &str) {
    respond_json(stream, status, &json!({ "error": message }));
}

fn integration_result(stream: &mut TcpStream, result: Result<Value, String>) {
    match result {
        Ok(value) => respond_json(stream, 200, &value),
        Err(message) => {
            let lower = message.to_ascii_lowercase();
            let bad_request = ["belum", "tidak valid", "wajib", "kosong", "tidak didukung", "harus", "kepanjangan"]
                .iter().any(|w| lower.contains(w));
            error(stream, if bad_request { 400 } else { 502 }, &message);
        }
    }
}

fn serve_sse(app: &App, stream: &mut TcpStream, screen: &str) {
    let (tx, rx) = mpsc::channel::<String>();
    if let Ok(mut clients) = app.clients.lock() {
        clients.push((truncate_text(screen, 32), tx));
    }
    let _ = stream.set_read_timeout(None);
    let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-store\r\nConnection: keep-alive\r\nX-Accel-Buffering: no\r\n\r\n";
    if stream.write_all(head.as_bytes()).is_err() {
        return;
    }
    let snapshot = json!({ "type": "snapshot", "data": app.snapshot() });
    if writeln!(stream, "data: {snapshot}\n").is_err() {
        return;
    }
    let _ = stream.flush();
    loop {
        match rx.recv_timeout(Duration::from_secs(15)) {
            Ok(line) => {
                if writeln!(stream, "data: {line}\n").is_err() {
                    return;
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if stream.write_all(b": ping\n\n").is_err() {
                    return;
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
        }
        if stream.flush().is_err() {
            return;
        }
    }
}

fn serve_local_file(stream: &mut TcpStream, dir: &Path, name: &str, media: bool) {
    let safe = if media { safe_media_name(name) } else { safe_sound_name(name) };
    let Some(name) = safe else {
        return error(stream, 404, "Berkas tidak ditemukan.");
    };
    // Symlink yang menunjuk keluar folder tidak dilayani.
    let (Ok(base), Ok(path)) = (dir.canonicalize(), dir.join(&name).canonicalize()) else {
        return error(stream, 404, "Berkas tidak ditemukan.");
    };
    if !path.starts_with(&base) {
        return error(stream, 404, "Berkas tidak ditemukan.");
    }
    match std::fs::read(&path) {
        Ok(bytes) => respond_bytes(
            stream, 200,
            if media { media_content_type(&name) } else { sound_content_type(&name) },
            &bytes,
        ),
        Err(_) => error(stream, 404, "Berkas tidak ditemukan."),
    }
}

fn upload_file(app: &App, stream: &mut TcpStream, req: &Request, media: bool) {
    let raw_name = req.query.get("name").cloned().unwrap_or_default();
    let safe = if media { safe_media_name(&raw_name) } else { safe_sound_name(&raw_name) };
    let Some(name) = safe else {
        return error(stream, 400, if media {
            "Nama media tidak aman atau ekstensinya bukan png, jpg, gif, webp, mp4, webm."
        } else {
            "Nama bunyi tidak aman atau ekstensinya bukan mp3, wav, ogg, m4a, webm."
        });
    };
    if req.body.is_empty() {
        return error(stream, 400, "Berkas kosong.");
    }
    let dir = if media { &app.media_dir } else { &app.sounds_dir };
    if std::fs::create_dir_all(dir).is_err() {
        return error(stream, 502, "Folder berkas tidak bisa dibuat.");
    }
    match std::fs::write(dir.join(&name), &req.body) {
        Ok(()) => {
            app.broadcast_state();
            respond_json(stream, 200, &json!({
                "ok": true, "name": name,
                "url": format!("{}/{name}", if media { "/media" } else { "/sounds" }),
                "size": req.body.len(),
            }));
        }
        Err(e) => error(stream, 502, &format!("Berkas tidak bisa disimpan: {e}")),
    }
}

fn delete_file(app: &App, stream: &mut TcpStream, body: &Value, media: bool) {
    let raw = body_str(body, "name").unwrap_or("");
    let safe = if media { safe_media_name(raw) } else { safe_sound_name(raw) };
    let Some(name) = safe else {
        return error(stream, 400, "Nama berkas tidak aman.");
    };
    let dir = if media { &app.media_dir } else { &app.sounds_dir };
    match std::fs::remove_file(dir.join(&name)) {
        Ok(()) => {
            app.broadcast_state();
            respond_json(stream, 200, &json!({ "ok": true, "name": name }));
        }
        Err(_) => error(stream, 404, "Berkas tidak ditemukan."),
    }
}

const MANIFEST: &str = r##"{
  "name": "UnicTocLite",
  "short_name": "UnicTocLite",
  "description": "Toolkit TikTok LIVE lokal",
  "lang": "id",
  "start_url": "/",
  "scope": "/",
  "display": "standalone",
  "background_color": "#0d100e",
  "theme_color": "#0d100e",
  "icons": [{ "src": "/icon.svg", "sizes": "any", "type": "image/svg+xml", "purpose": "any" }]
}
"##;

const SERVICE_WORKER: &str = r#"const CACHE = "unictoclite-v1";
self.addEventListener("install", event => {
  event.waitUntil(caches.open(CACHE).then(cache => cache.addAll(["/", "/icon.svg", "/manifest.webmanifest"])).then(() => self.skipWaiting()));
});
self.addEventListener("activate", event => event.waitUntil(self.clients.claim()));
self.addEventListener("fetch", event => {
  const url = new URL(event.request.url);
  if (event.request.method !== "GET" || url.pathname.startsWith("/api/")) return;
  event.respondWith(fetch(event.request).then(response => {
    const copy = response.clone();
    caches.open(CACHE).then(cache => cache.put(event.request, copy));
    return response;
  }).catch(() => caches.match(event.request)));
});
"#;

const ICON_SVG: &str = r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 128 128"><rect width="128" height="128" rx="24" fill="#0d100e"/><rect x="22" y="62" width="14" height="42" rx="4" fill="#22c55e"/><rect x="46" y="42" width="14" height="62" rx="4" fill="#e8f5e9"/><rect x="70" y="54" width="14" height="50" rx="4" fill="#22c55e"/><circle cx="99" cy="32" r="11" fill="#e5484d"/></svg>
"##;

fn sync_config_to_state(s: &mut Inner) {
    s.games.wheel.items = s.config.wheel_items.clone();
    s.games.wheels = s.config.wheels.iter().map(|w| {
        let mut state = s.games.wheels.iter().find(|x| x.id == w.id).cloned()
            .unwrap_or_default();
        state.id = w.id.clone();
        state.name = w.name.clone();
        state.segments = w.segments.clone();
        state
    }).collect();
    if !s.games.challenge.active {
        s.games.challenge.title = s.config.challenge.title.clone();
        s.games.challenge.target = s.config.challenge.target;
        s.games.challenge.event_kind = s.config.challenge.event_kind.clone();
        if s.games.challenge.current == 0 {
            s.games.challenge.stage_index = 0;
            s.games.challenge.completed_stages.clear();
            s.games.challenge.last_reward.clear();
        }
    }
    if !s.games.likeathon.active {
        s.games.likeathon.target = s.config.likeathon.target;
    }
    if !s.countdown.active {
        s.countdown.label = s.config.countdown.label.clone();
        s.countdown.remaining_sec = s.config.countdown.duration_sec as i64;
    }
    let per_level = s.config.points.points_per_level;
    for viewer in s.data.viewers.values_mut() {
        viewer.level = level_for(viewer.points, per_level);
    }
}

fn apply_config(app: &App, config: Config) -> Config {
    let config = config.sanitized();
    {
        let mut s = app.lock();
        s.config = config.clone();
        sync_config_to_state(&mut s);
    }
    app.save_config(&config);
    app.broadcast(&json!({ "type": "config", "config": config }));
    app.broadcast_state();
    config
}

// ---------- Kontrol manual ----------

fn manual_timer(s: &mut Inner, kind: &str, body: &Value) -> Result<Value, String> {
    let action = body_str(body, "action").unwrap_or("");
    let seconds = body_i64(body, "seconds").or_else(|| body_i64(body, "amount"));
    let amount = body_i64(body, "amount").or_else(|| body_i64(body, "seconds")).unwrap_or(0);
    let now = now_ms();
    refresh_timers(s, now);
    if action == "preset" && matches!(kind, "subathon" | "countdown") {
        let id = body_str(body, "presetId").or_else(|| body_str(body, "id"))
            .ok_or("presetId wajib diisi")?;
        let preset = apply_timer_preset(s, id, Some(kind))?;
        return Ok(json!({ "ok": true, "preset": preset, "games": s.games, "countdown": s.countdown }));
    }
    match (kind, action) {
        ("subathon", "start") => start_subathon(s, seconds.filter(|n| *n > 0).unwrap_or(s.config.subathon.initial_sec)),
        ("subathon", "pause") => s.games.subathon.paused = s.games.subathon.active,
        ("subathon", "resume") => {
            if s.games.subathon.active && s.games.subathon.paused {
                s.games.subathon.paused = false;
                s.games.subathon.ends_at = Some(now + s.games.subathon.remaining_sec.max(0) as u64 * 1000);
            }
        }
        ("subathon", "add") => add_subathon_seconds(s, seconds.unwrap_or(0)),
        ("subathon", "reset") => s.games.subathon = SubathonState::default(),
        ("challenge", "start") => {
            s.games.challenge = ChallengeState {
                active: true,
                title: body_str(body, "title").map(|t| truncate_text(t, 80))
                    .filter(|t| !t.is_empty()).unwrap_or_else(|| s.config.challenge.title.clone()),
                current: 0,
                target: body_u64(body, "target").filter(|n| *n > 0).unwrap_or(s.config.challenge.target).min(1_000_000_000),
                event_kind: body_str(body, "eventKind")
                    .filter(|k| EVENT_KINDS.contains(k) || *k == "coins")
                    .map(String::from).unwrap_or_else(|| s.config.challenge.event_kind.clone()),
                ..ChallengeState::default()
            };
        }
        ("challenge", "stop") => s.games.challenge.active = false,
        ("challenge", "add") => {
            s.games.challenge.current = (s.games.challenge.current + amount).max(0);
        }
        ("challenge", "reset") => {
            s.games.challenge.active = false;
            s.games.challenge.current = 0;
            s.games.challenge.stage_index = 0;
            s.games.challenge.completed_stages.clear();
            s.games.challenge.last_reward.clear();
        }
        ("likeathon", "start") => {
            s.games.likeathon.active = true;
            s.games.likeathon.target = body_u64(body, "target").filter(|n| *n > 0).unwrap_or(s.config.likeathon.target);
            s.games.likeathon.last_decay_at = now;
            let duration = body_u64(body, "durationSec").unwrap_or(s.config.likeathon.duration_sec);
            s.games.likeathon.ends_at = (duration > 0).then(|| now + duration * 1000);
        }
        ("likeathon", "stop") => s.games.likeathon.active = false,
        ("likeathon", "add") => {
            s.games.likeathon.current = (s.games.likeathon.current as i64 + amount).max(0) as u64;
        }
        ("likeathon", "reset") => {
            s.games.likeathon = LikeathonState { target: s.config.likeathon.target, ..LikeathonState::default() };
        }
        ("countdown", "start") => start_countdown(
            s,
            seconds.filter(|n| *n > 0).unwrap_or(s.config.countdown.duration_sec as i64),
            body_str(body, "label").unwrap_or(""),
        ),
        ("countdown", "pause") => s.countdown.paused = s.countdown.active,
        ("countdown", "resume") => {
            if s.countdown.active && s.countdown.paused {
                s.countdown.paused = false;
                s.countdown.ends_at = Some(now + s.countdown.remaining_sec.max(0) as u64 * 1000);
            }
        }
        ("countdown", "reset") => {
            s.countdown.active = false;
            s.countdown.paused = false;
            s.countdown.ends_at = None;
            s.countdown.remaining_sec = s.config.countdown.duration_sec as i64;
        }
        ("coinJar", "reset") => s.games.coin_jar = CoinJarState::default(),
        ("coinMatch", "start") => {
            let duration = seconds.filter(|n| *n > 0).unwrap_or(300);
            s.games.coin_match = CoinMatchState {
                active: true, ends_at: Some(now + duration as u64 * 1000), ..CoinMatchState::default()
            };
        }
        ("coinMatch", "stop") => s.games.coin_match.active = false,
        ("coinMatch", "reset") => s.games.coin_match = CoinMatchState::default(),
        ("giftBattle", "start") => s.games.gift_battle = GiftBattleState { active: true, ..GiftBattleState::default() },
        ("giftBattle", "stop") => s.games.gift_battle.active = false,
        ("giftBattle", "reset") => s.games.gift_battle = GiftBattleState::default(),
        _ => return Err(format!("Aksi {kind} tidak dikenal: {action}")),
    }
    Ok(json!({ "ok": true, "games": s.games, "countdown": s.countdown }))
}

fn starter_rules() -> Vec<Rule> {
    let rule = |id: &str, name: &str, trigger: &str, text: &str, sound: &str| Rule {
        id: id.into(),
        name: name.into(),
        trigger: trigger.into(),
        actions: vec![
            RuleAction { kind: "alert".into(), value: text.into(), ..RuleAction::default() },
            RuleAction { kind: "sound".into(), value: sound.into(), ..RuleAction::default() },
        ],
        ..Rule::default()
    };
    vec![
        rule("starter-follow", "Alert follow", "follow", "{user} baru follow", "pop"),
        rule("starter-like", "Alert like", "like", "{user} memberi {count} like", "beep"),
        rule("starter-gift", "Alert gift", "gift", "{user} mengirim {gift} {count} kali", "coin"),
        rule("starter-sub", "Alert subscriber", "subscribe", "{user} baru subscribe", "fanfare"),
    ]
}

fn profile_name(raw: &str) -> Option<String> {
    let name = truncate_text(raw.trim(), 48);
    (!name.is_empty()).then_some(name)
}

fn safe_export(mut config: Config, include_webhooks: bool) -> Config {
    if !include_webhooks {
        config.webhooks.clear();
        config.tts.viewer_voices.clear();
        for rule in &mut config.rules {
            rule.actions.retain(|a| a.kind != "webhook");
        }
        for preset in &mut config.actions {
            preset.actions.retain(|a| a.kind != "webhook");
        }
        for wheel in &mut config.wheels {
            for seg in &mut wheel.segments {
                seg.actions.retain(|a| a.kind != "webhook");
            }
        }
        for stage in &mut config.challenge.stages {
            stage.actions.retain(|a| a.kind != "webhook");
        }
    }
    config
}

// ---------- Area preset selektif ----------

fn area_fields(area: &str) -> Option<&'static [&'static str]> {
    Some(match area {
        "alerts" => &["alerts", "alertsEnabled", "rules", "actions", "giftTriggers"],
        "overlays" => &["overlay", "screens", "giftCounters", "coinJar", "giftBattle"],
        "chat" => &["commands"],
        "tts" => &["tts"],
        "pointsGoals" => &[
            "goals", "points", "pollMode", "wheelItems", "wheels", "subathon",
            "challenge", "likeathon", "countdown", "timerPresets", "giftGroups",
        ],
        "profile" => &["username"],
        "connections" => &["webhooks"],
        _ => return None,
    })
}

fn parse_areas(raw: Option<&Value>, query: Option<&String>) -> Result<Option<Vec<String>>, String> {
    let items: Vec<String> = match (raw, query) {
        (Some(Value::Array(items)), _) => items.iter()
            .filter_map(Value::as_str).map(String::from).collect(),
        (Some(Value::String(text)), _) => text.split(',').map(|x| x.trim().to_string()).collect(),
        (Some(_), _) => return Err("areas harus array atau teks berkoma".into()),
        (None, Some(text)) => text.split(',').map(|x| x.trim().to_string()).collect(),
        (None, None) => return Ok(None),
    };
    let mut out: Vec<String> = Vec::new();
    for item in items.into_iter().filter(|x| !x.is_empty()) {
        if area_fields(&item).is_none() {
            return Err(format!(
                "Area tidak dikenal: {item}. Pakai alerts, overlays, chat, tts, pointsGoals, profile, connections"
            ));
        }
        if !out.contains(&item) { out.push(item); }
    }
    if out.is_empty() {
        return Err("areas kosong".into());
    }
    Ok(Some(out))
}

fn include_webhooks(body: &Value, req: &Request) -> bool {
    body.get("includeWebhooks").and_then(Value::as_bool).unwrap_or(false)
        || body.get("includeWebhooks").and_then(Value::as_str) == Some("1")
        || req.query.get("includeWebhooks").map(|v| v == "1").unwrap_or(false)
}

/// Ekspor selektif. Tanpa includeWebhooks eksplisit, area connections tidak
/// membawa webhook sama sekali dan aksi webhook area lain sudah dibuang
/// safe_export. Secret integrasi memang tidak pernah ada di config.
fn selective_export(config: Config, areas: &[String], include: bool) -> Value {
    let full = serde_json::to_value(safe_export(config, include)).unwrap_or(Value::Null);
    let mut partial = serde_json::Map::new();
    for area in areas {
        for field in area_fields(area).unwrap_or(&[]) {
            if *field == "webhooks" && !include { continue; }
            if let Some(value) = full.get(*field) {
                partial.insert(field.to_string(), value.clone());
            }
        }
    }
    json!({ "areas": areas, "config": partial })
}

/// Gabung hanya kunci yang ada dan diizinkan area ke config dasar, jadi
/// berkas parsial tidak mereset area lain ke bawaan.
fn selective_merge(base: &Config, source: &Value, areas: &[String], include: bool) -> Result<Config, String> {
    let mut merged = serde_json::to_value(base).map_err(|e| e.to_string())?;
    let object = source.as_object().ok_or("config harus objek JSON")?;
    for area in areas {
        for field in area_fields(area).unwrap_or(&[]) {
            if *field == "webhooks" && !include { continue; }
            if let Some(value) = object.get(*field) {
                merged[*field] = value.clone();
            }
        }
    }
    serde_json::from_value::<Config>(merged)
        .map(Config::sanitized)
        .map_err(|e| format!("Config tidak valid: {e}"))
}

fn respond_mutation(
    app: &App,
    stream: &mut TcpStream,
    change: impl FnOnce(&mut Inner) -> Result<Value, String>,
) {
    let (result, dirty) = {
        let mut s = app.lock();
        let result = change(&mut s);
        (result, take_dirty(&mut s, true))
    };
    app.persist(dirty);
    match result {
        Ok(value) => {
            app.broadcast_state();
            respond_json(stream, 200, &value);
        }
        Err(message) => error(stream, 400, &message),
    }
}

fn redirect_uri(req: &Request) -> String {
    let host = if !req.host.is_empty()
        && req.host.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | ':' | '-' | '[' | ']'))
    {
        req.host.clone()
    } else {
        "127.0.0.1:3000".into()
    };
    format!("http://{host}/api/spotify/callback")
}

fn handle_wheel_spin(app: &App, stream: &mut TcpStream, id: Option<String>) {
    let (result, effects, external, dirty) = {
        let mut s = app.lock();
        let mut effects = Vec::new();
        let mut external = Vec::new();
        let result = match &id {
            Some(id) => {
                let ev = system_event("Roda diputar manual");
                spin_named_wheel(&mut s, id, &ev, &mut effects, &mut external)
                    .map(|e| json!({ "ok": true, "effect": e, "effects": effects, "games": s.games }))
                    .ok_or_else(|| format!("Roda tidak ditemukan: {id}"))
            }
            None => {
                let e = spin_wheel(&mut s);
                effects.push(e.clone());
                Ok(json!({ "ok": true, "effect": e, "effects": effects, "games": s.games }))
            }
        };
        (result, effects, external, take_dirty(&mut s, true))
    };
    app.persist(dirty);
    match result {
        Ok(value) => {
            app.broadcast_effects(effects, "Roda diputar");
            app.broadcast_state();
            app.spawn_external(external);
            respond_json(stream, 200, &value);
        }
        Err(message) => error(stream, 404, &message),
    }
}

fn handle(app: &Arc<App>, stream: &mut TcpStream) {
    let Some(req) = read_request(stream) else { return };
    CORS_ORIGIN.with(|origin| *origin.borrow_mut() = None);
    if req.path == "/api/control" && !req.origin.is_empty() {
        if !control_origin_allowed(&req.origin) {
            return error(stream, 403, "Origin ini tidak boleh memanggil kontrol lokal.");
        }
        CORS_ORIGIN.with(|origin| *origin.borrow_mut() = Some(req.origin.clone()));
    }
    if req.method == "OPTIONS" && req.path == "/api/control" {
        if req.origin.is_empty() {
            return error(stream, 400, "Preflight tanpa Origin.");
        }
        let private = if req.private_network {
            "Access-Control-Allow-Private-Network: true\r\n"
        } else {
            ""
        };
        let _ = write!(
            stream,
            "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nAccess-Control-Allow-Origin: {}\r\nVary: Origin\r\nAccess-Control-Allow-Methods: POST, OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type\r\nAccess-Control-Max-Age: 600\r\n{private}Connection: close\r\n\r\n",
            req.origin
        );
        return;
    }
    if req.too_large {
        return error(stream, 413, "Isi permintaan terlalu besar.");
    }
    let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
    match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => respond(stream, 200, "text/html; charset=utf-8", INDEX_HTML),
        ("GET", "/manifest.webmanifest") => respond(stream, 200, "application/manifest+json; charset=utf-8", MANIFEST),
        ("GET", "/sw.js") => respond(stream, 200, "text/javascript; charset=utf-8", SERVICE_WORKER),
        ("GET", "/icon.svg") => respond(stream, 200, "image/svg+xml", ICON_SVG),
        ("GET", "/api/health") => {
            let s = app.lock();
            respond_json(stream, 200, &json!({
                "ok": true, "status": s.status, "simulate": s.simulate,
                "liveConfigured": app.euler_key.is_some(),
            }));
        }
        ("GET", "/api/state") => respond_json(stream, 200, &app.snapshot()),
        ("GET", "/api/events") => {
            let screen = req.query.get("screen").cloned().unwrap_or_else(|| "default".into());
            serve_sse(app, stream, &screen);
        }
        ("GET", "/api/viewers") => {
            let s = app.lock();
            let query = req.query.get("q").cloned().unwrap_or_default().to_ascii_lowercase();
            let limit = req.query.get("limit").and_then(|v| v.parse().ok()).unwrap_or(500).clamp(1, 5000);
            let viewers: Vec<Viewer> = sorted_viewers(&s, 5000).into_iter()
                .filter(|v| query.is_empty()
                    || v.unique_id.to_ascii_lowercase().contains(&query)
                    || v.nickname.to_ascii_lowercase().contains(&query))
                .take(limit).collect();
            respond_json(stream, 200, &json!({ "viewers": viewers }));
        }
        ("GET", "/api/leaderboard") => {
            let snap = app.snapshot();
            respond_json(stream, 200, &json!({
                "leaderboard": snap["leaderboard"],
                "topGifters": snap["topGifters"],
                "topLikers": snap["topLikers"],
            }));
        }
        ("GET", "/api/sessions") => {
            respond_json(stream, 200, &json!({ "sessions": app.lock().data.sessions }));
        }
        ("GET", "/api/ledger") => {
            let s = app.lock();
            let ledger: Vec<LedgerEntry> = s.data.ledger.iter().rev().take(500).cloned().collect();
            respond_json(stream, 200, &json!({ "ledger": ledger }));
        }
        ("GET", "/api/gifts") => {
            let s = app.lock();
            let mut gifts: BTreeMap<String, Value> = SIM_GIFTS.iter()
                .map(|(name, coins)| (name.to_string(), json!({ "giftName": name, "coins": coins, "seen": 0 })))
                .collect();
            for (name, (coins, seen)) in &s.observed_gifts {
                gifts.insert(name.clone(), json!({ "giftName": name, "coins": coins, "seen": seen }));
            }
            respond_json(stream, 200, &json!({ "gifts": gifts.into_values().collect::<Vec<_>>() }));
        }
        ("GET", "/api/sounds") => {
            respond_json(stream, 200, &json!({ "sounds": app.files_list(&app.sounds_dir, "/sounds", false) }));
        }
        ("GET", "/api/media") => {
            respond_json(stream, 200, &json!({ "media": app.files_list(&app.media_dir, "/media", true) }));
        }
        ("GET", "/api/integrations") => respond_json(stream, 200, &app.integrations.status()),
        ("GET", "/api/config/export") => {
            let include = req.query.get("includeWebhooks").map(|v| v == "1").unwrap_or(false);
            match parse_areas(None, req.query.get("areas")) {
                Ok(Some(areas)) => respond_json(stream, 200,
                    &selective_export(app.lock().config.clone(), &areas, include)),
                Ok(None) => {
                    let config = safe_export(app.lock().config.clone(), include);
                    respond_json(stream, 200, &serde_json::to_value(config).unwrap_or(Value::Null));
                }
                Err(message) => error(stream, 400, &message),
            }
        }
        ("GET", "/api/profiles") => {
            let s = app.lock();
            respond_json(stream, 200, &json!({
                "active": s.data.active_profile,
                "names": s.data.profiles.keys().collect::<Vec<_>>(),
            }));
        }
        ("GET", "/api/profiles/export") => {
            let name = req.query.get("name").cloned().unwrap_or_default();
            let s = app.lock();
            match (s.data.profiles.get(&name), parse_areas(None, req.query.get("areas"))) {
                (_, Err(message)) => error(stream, 400, &message),
                (Some(config), Ok(Some(areas))) => {
                    let mut out = selective_export(config.clone(), &areas,
                        req.query.get("includeWebhooks").map(|v| v == "1").unwrap_or(false));
                    out["name"] = json!(name);
                    respond_json(stream, 200, &out);
                }
                (Some(config), Ok(None)) => respond_json(stream, 200, &json!({
                    "name": name, "config": safe_export(config.clone(), false),
                })),
                (None, _) => error(stream, 404, "Profil tidak ditemukan."),
            }
        }
        ("GET", "/api/obs/scenes") => integration_result(stream, app.integrations.obs_scenes()),
        ("GET", "/api/spotify/status") => respond_json(stream, 200, &app.integrations.spotify_status()),
        ("GET", "/api/spotify/now") => integration_result(stream, app.integrations.spotify_now()),
        ("GET", "/api/spotify/search") => {
            let q = req.query.get("q").cloned().unwrap_or_default();
            if q.trim().is_empty() {
                error(stream, 400, "Kata cari Spotify kosong.");
            } else {
                integration_result(stream, app.integrations.spotify_search(&q));
            }
        }
        ("GET", "/api/spotify/login") => match app.integrations.spotify_login_url(&redirect_uri(&req)) {
            Ok(url) => {
                let _ = write!(stream, "HTTP/1.1 302 Found\r\nLocation: {url}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            }
            Err(message) => error(stream, 400, &message),
        },
        ("GET", "/api/spotify/callback") => {
            let code = req.query.get("code").cloned().unwrap_or_default();
            let state = req.query.get("state").cloned().unwrap_or_default();
            if code.is_empty() {
                error(stream, 400, "Kode Spotify tidak ada di callback.");
            } else {
                match app.integrations.spotify_callback(&code, &state, &redirect_uri(&req)) {
                    Ok(_) => respond(stream, 200, "text/html; charset=utf-8",
                        "<!doctype html><html lang=\"id\"><meta charset=\"utf-8\"><title>UnicTocLite</title><body style=\"font-family:system-ui;background:#0d100e;color:#e8f5e9;padding:32px\"><h1>Spotify terhubung</h1><p>Tab ini boleh ditutup. Kembali ke <a style=\"color:#22c55e\" href=\"/\">dashboard UnicTocLite</a>.</p>"),
                    Err(message) => error(stream, 502, &message),
                }
            }
        }
        ("GET", path) if path.starts_with("/overlay/") || path == "/dock" || path.starts_with("/dock/") => {
            respond(stream, 200, "text/html; charset=utf-8", OVERLAY_HTML)
        }
        ("GET", path) if path.starts_with("/sounds/") => {
            serve_local_file(stream, &app.sounds_dir, &percent_decode(&path["/sounds/".len()..]), false)
        }
        ("GET", path) if path.starts_with("/media/") => {
            serve_local_file(stream, &app.media_dir, &percent_decode(&path["/media/".len()..]), true)
        }

        ("POST", "/api/config") | ("POST", "/api/config/import") => {
            let raw = body.get("config").cloned().unwrap_or_else(|| body.clone());
            let areas = if req.path.ends_with("import") {
                match parse_areas(body.get("areas"), req.query.get("areas")) {
                    Ok(areas) => areas,
                    Err(message) => return error(stream, 400, &message),
                }
            } else { None };
            let parsed = match &areas {
                Some(areas) => selective_merge(&app.lock().config, &raw, areas, include_webhooks(&body, &req)),
                None => serde_json::from_value::<Config>(raw)
                    .map_err(|e| format!("Config tidak valid: {e}")),
            };
            match parsed {
                Ok(config) => {
                    if req.path.ends_with("import") {
                        let dirty = {
                            let mut s = app.lock();
                            s.data.undo_config = Some(s.config.clone());
                            s.data_dirty = true;
                            take_dirty(&mut s, true)
                        };
                        app.persist(dirty);
                    }
                    let config = apply_config(app, config);
                    respond_json(stream, 200, &json!({ "ok": true, "config": config }));
                }
                Err(message) => error(stream, 400, &message),
            }
        }
        ("POST", "/api/connect") => {
            let username = clean_username(body_str(&body, "username").unwrap_or(""));
            if !valid_username(&username) {
                return error(stream, 400, "Username kosong atau mengandung karakter yang tidak didukung.");
            }
            let Some(key) = app.euler_key.clone() else {
                return error(stream, 400,
                    "Koneksi live butuh EULER_API_KEY. Buat API key gratis di eulerstream.com, set env EULER_API_KEY, lalu jalankan ulang. Simulator jalan tanpa key.");
            };
            stop_simulator(app);
            let (generation, config, dirty) = {
                let mut s = app.lock();
                s.generation += 1;
                s.counters = Counters::default();
                s.events.clear();
                s.username = username.clone();
                s.config.username = username.clone();
                s.started_at = Some(now_ms());
                start_session(&mut s, &username);
                (s.generation, s.config.clone(), take_dirty(&mut s, true))
            };
            app.save_config(&config);
            app.persist(dirty);
            app.set_status("connecting", &format!("Menghubungkan ke @{username} ..."));
            let app2 = Arc::clone(app);
            std::thread::spawn(move || euler::run(&app2, &username, &key, generation));
            respond_json(stream, 200, &json!({ "ok": true, "status": "connecting" }));
        }
        ("POST", "/api/disconnect") => {
            stop_simulator(app);
            let dirty = {
                let mut s = app.lock();
                s.generation += 1;
                end_session(&mut s);
                take_dirty(&mut s, true)
            };
            app.persist(dirty);
            app.set_status("disconnected", "Terputus.");
            respond_json(stream, 200, &json!({ "ok": true }));
        }
        ("POST", "/api/reset") => respond_mutation(app, stream, |s| {
            s.counters = Counters::default();
            s.events.clear();
            s.completed_goals.clear();
            Ok(json!({ "ok": true }))
        }),
        ("POST", "/api/simulate/start") => {
            start_simulator(app);
            respond_json(stream, 200, &json!({ "ok": true, "simulate": true }));
        }
        ("POST", "/api/simulate/stop") => {
            stop_simulator(app);
            app.set_status("disconnected", "Simulator berhenti.");
            respond_json(stream, 200, &json!({ "ok": true, "simulate": false }));
        }
        ("POST", "/api/viewers/adjust") => {
            let body = body.clone();
            respond_mutation(app, stream, move |s| {
                let unique_id = body_str(&body, "uniqueId").or_else(|| body_str(&body, "user"))
                    .map(|u| truncate_text(u.trim().trim_start_matches('@'), 64))
                    .filter(|u| !u.is_empty())
                    .ok_or("uniqueId wajib diisi")?;
                let key = viewer_key(&unique_id);
                let nickname = body_str(&body, "nickname").map(|n| truncate_text(n, 80));
                s.data.viewers.entry(key).or_insert_with(|| Viewer {
                    unique_id: unique_id.clone(),
                    nickname: nickname.clone().unwrap_or_else(|| unique_id.clone()),
                    level: 1, first_seen: now_ms(), last_seen: now_ms(), ..Viewer::default()
                });
                if let Some(nickname) = nickname.filter(|n| !n.is_empty()) {
                    if let Some(viewer) = s.data.viewers.get_mut(&viewer_key(&unique_id)) {
                        viewer.nickname = nickname;
                    }
                }
                let current = s.data.viewers.get(&viewer_key(&unique_id)).map(|v| v.points).unwrap_or(0);
                let delta = if let Some(points) = body_i64(&body, "points") {
                    points.clamp(-1_000_000_000, 1_000_000_000) - current
                } else {
                    body_i64(&body, "delta").unwrap_or(0).clamp(-1_000_000_000, 1_000_000_000)
                };
                add_points_reason(s, &unique_id, delta, "manual");
                s.data_dirty = true;
                Ok(json!({ "ok": true, "viewer": s.data.viewers.get(&viewer_key(&unique_id)) }))
            });
        }
        ("POST", "/api/goals/manual") | ("POST", "/api/goals/poll") => {
            let (result, effects, external, dirty) = {
                let mut s = app.lock();
                let mut effects = Vec::new();
                let mut external = Vec::new();
                let result = (|| -> Result<Value, String> {
                    if req.path.ends_with("poll") {
                        let goal = body_str(&body, "goal");
                        let option = body_str(&body, "option").map(String::from)
                            .or_else(|| body_i64(&body, "option").map(|n| n.to_string()))
                            .ok_or("option wajib diisi")?;
                        let answer = vote_poll(&mut s, goal, &option)
                            .ok_or("Poll atau pilihan tidak ditemukan")?;
                        return Ok(json!({ "ok": true, "message": answer }));
                    }
                    let name = body_str(&body, "goal").ok_or("goal wajib diisi")?.to_string();
                    if s.config.goals.get(&name).is_none() {
                        return Err(format!("Goal tidak dikenal: {name}"));
                    }
                    let value = if let Some(value) = body_i64(&body, "value") {
                        value
                    } else {
                        goal_current(&s, &name) + body_i64(&body, "delta").unwrap_or(0)
                    };
                    set_goal_value(&mut s, &name, value);
                    Ok(json!({ "ok": true, "goal": name, "value": goal_current(&s, &name) }))
                })();
                if result.is_ok() {
                    let ev = Event {
                        id: 0, time: now_ms(), kind: "system".into(), user: None,
                        text: "Goal diubah manual".into(), gift_name: String::new(),
                        coins: 0, count: 0, total: None,
                    };
                    process_goal_completions(&mut s, &ev, &mut effects, &mut external);
                }
                (result, effects, external, take_dirty(&mut s, true))
            };
            app.persist(dirty);
            match result {
                Ok(value) => {
                    if !effects.is_empty() {
                        app.broadcast_effects(effects, "Goal tercapai");
                    }
                    app.broadcast_state();
                    app.spawn_external(external);
                    respond_json(stream, 200, &value);
                }
                Err(message) => error(stream, 400, &message),
            }
        }
        ("POST", "/api/games/wheel/spin") | ("POST", "/api/games/wheels/spin") => {
            let id = body_str(&body, "id").or_else(|| body_str(&body, "wheelId"))
                .map(|x| x.trim().to_string()).filter(|x| !x.is_empty());
            if req.path.contains("wheels") && id.is_none() {
                error(stream, 400, "id roda wajib diisi.");
            } else {
                handle_wheel_spin(app, stream, id);
            }
        }
        ("POST", "/api/timers/preset") => {
            let body = body.clone();
            respond_mutation(app, stream, move |s| {
                let id = body_str(&body, "presetId").or_else(|| body_str(&body, "id"))
                    .ok_or("presetId wajib diisi")?.to_string();
                let preset = apply_timer_preset(s, &id, None)?;
                Ok(json!({ "ok": true, "preset": preset, "games": s.games, "countdown": s.countdown }))
            });
        }
        ("POST", "/api/games/subathon") => {
            let body = body.clone();
            respond_mutation(app, stream, move |s| manual_timer(s, "subathon", &body));
        }
        ("POST", "/api/games/challenge") => {
            let (result, effects, external, dirty) = {
                let mut s = app.lock();
                let mut effects = Vec::new();
                let mut external = Vec::new();
                let result = manual_timer(&mut s, "challenge", &body).map(|_| {
                    if body_str(&body, "action") == Some("add") {
                        let ev = system_event("Challenge diubah manual");
                        process_challenge_stages(&mut s, &ev, &mut effects, &mut external);
                    }
                    json!({ "ok": true, "effects": effects, "games": s.games, "countdown": s.countdown })
                });
                (result, effects, external, take_dirty(&mut s, true))
            };
            app.persist(dirty);
            match result {
                Ok(value) => {
                    if !effects.is_empty() { app.broadcast_effects(effects, "Tahap challenge"); }
                    app.broadcast_state();
                    app.spawn_external(external);
                    respond_json(stream, 200, &value);
                }
                Err(message) => error(stream, 400, &message),
            }
        }
        ("POST", "/api/games/likeathon") => {
            let body = body.clone();
            respond_mutation(app, stream, move |s| manual_timer(s, "likeathon", &body));
        }
        ("POST", "/api/games/coin-jar") => {
            let body = body.clone();
            respond_mutation(app, stream, move |s| manual_timer(s, "coinJar", &body));
        }
        ("POST", "/api/games/coin-match") => {
            let body = body.clone();
            respond_mutation(app, stream, move |s| manual_timer(s, "coinMatch", &body));
        }
        ("POST", "/api/games/gift-battle") => {
            let body = body.clone();
            respond_mutation(app, stream, move |s| manual_timer(s, "giftBattle", &body));
        }
        ("POST", "/api/countdown") => {
            let body = body.clone();
            respond_mutation(app, stream, move |s| manual_timer(s, "countdown", &body));
        }
        ("POST", "/api/points/drop") => {
            // Bagi poin
            // manual ke penonton sesi atau semua, tercatat di ledger.
            let body = body.clone();
            respond_mutation(app, stream, move |s| {
                let amount = body_i64(&body, "amount").unwrap_or(0).clamp(-1_000_000, 1_000_000);
                if amount == 0 { return Err("amount wajib bukan nol".into()); }
                let keys: Vec<String> = if body_str(&body, "mode") == Some("all") {
                    s.data.viewers.keys().cloned().collect()
                } else {
                    s.session_seen.iter().cloned().collect()
                };
                for key in &keys {
                    add_points_reason(s, key, amount, "points drop manual");
                }
                Ok(json!({ "ok": true, "users": keys.len(), "amount": amount }))
            });
        }
        ("POST", "/api/points/halving") => respond_mutation(app, stream, |s| {
            // Separuh saldo semua
            // penonton, tercatat per penonton di ledger.
            let keys: Vec<String> = s.data.viewers.keys().cloned().collect();
            for key in &keys {
                let points = s.data.viewers.get(key).map(|v| v.points).unwrap_or(0);
                add_points_reason(s, key, points / 2 - points, "halving manual");
            }
            Ok(json!({ "ok": true, "users": keys.len() }))
        }),
        ("POST", "/api/rules/starter") => respond_mutation(app, stream, |s| {
            let mut added = 0;
            for rule in starter_rules() {
                if !s.config.rules.iter().any(|r| r.id == rule.id) {
                    s.config.rules.push(rule);
                    added += 1;
                }
            }
            s.config_dirty = true;
            Ok(json!({ "ok": true, "added": added, "rules": s.config.rules }))
        }),
        ("POST", "/api/sounds") => upload_file(app, stream, &req, false),
        ("POST", "/api/media") => upload_file(app, stream, &req, true),
        ("POST", "/api/sounds/delete") => delete_file(app, stream, &body, false),
        ("POST", "/api/media/delete") => delete_file(app, stream, &body, true),
        ("POST", "/api/replies/clear") => respond_mutation(app, stream, |s| {
            s.data.replies.clear();
            s.data_dirty = true;
            Ok(json!({ "ok": true }))
        }),
        ("POST", "/api/sessions/end") => respond_mutation(app, stream, |s| {
            end_session(s);
            Ok(json!({ "ok": true, "sessions": s.data.sessions }))
        }),
        ("POST", "/api/soundboard") => {
            let sound = body_str(&body, "sound").unwrap_or("coin").to_string();
            if !valid_sound_ref(&sound) {
                error(stream, 400, "Bunyi tidak dikenal atau nama berkas tidak aman.");
            } else {
                let mut e = effect("sound", "done", &sound, "", 0);
                if safe_sound_name(&sound).is_some() {
                    e["url"] = json!(format!("/sounds/{sound}"));
                }
                app.broadcast_effects(vec![e], "Aksi manual");
                respond_json(stream, 200, &json!({ "ok": true }));
            }
        }
        ("POST", "/api/alert") => {
            let text = truncate_text(body_str(&body, "text").unwrap_or(""), 300);
            let media = body_str(&body, "media").and_then(safe_media_name);
            if text.is_empty() && media.is_none() {
                error(stream, 400, "text atau media wajib diisi.");
            } else {
                let mut e = effect(if media.is_some() { "media" } else { "alert" }, "done",
                    media.as_deref().unwrap_or(&text), body_str(&body, "screen").unwrap_or("default"), 0);
                e["screen"] = json!(body_str(&body, "screen").unwrap_or("default"));
                e["durationMs"] = json!(body_u64(&body, "durationMs").unwrap_or(5000).min(120_000));
                e["volume"] = json!(body.get("volume").and_then(Value::as_f64).unwrap_or(1.0).clamp(0.0, 1.0));
                e["label"] = json!(text);
                if let Some(name) = media {
                    e["url"] = json!(format!("/media/{name}"));
                }
                app.broadcast_effects(vec![e], "Aksi manual");
                respond_json(stream, 200, &json!({ "ok": true }));
            }
        }
        ("POST", "/api/control") => {
            let action = body_str(&body, "action").unwrap_or("");
            let value = body_str(&body, "value").unwrap_or("").to_string();
            let amount = body_i64(&body, "amount").unwrap_or(0);
            match action {
                "spin" => handle_wheel_spin(app, stream,
                    (!value.trim().is_empty()).then(|| value.trim().to_string())),
                "simulateStart" => {
                    start_simulator(app);
                    respond_json(stream, 200, &json!({ "ok": true, "simulate": true }));
                }
                "simulateStop" => {
                    stop_simulator(app);
                    app.set_status("disconnected", "Simulator berhenti.");
                    respond_json(stream, 200, &json!({ "ok": true, "simulate": false }));
                }
                "reset" => respond_mutation(app, stream, |s| {
                    s.counters = Counters::default();
                    s.events.clear();
                    s.completed_goals.clear();
                    Ok(json!({ "ok": true }))
                }),
                "subathonAdd" => respond_mutation(app, stream, move |s| {
                    add_subathon_seconds(s, amount);
                    Ok(json!({ "ok": true, "games": s.games }))
                }),
                "countdownStart" => respond_mutation(app, stream, move |s| {
                    let seconds = if amount > 0 { amount } else { s.config.countdown.duration_sec as i64 };
                    start_countdown(s, seconds, &value);
                    Ok(json!({ "ok": true, "countdown": s.countdown }))
                }),
                "scene" => {
                    if value.is_empty() {
                        error(stream, 400, "Nama scene kosong.");
                    } else {
                        integration_result(stream, app.integrations.obs_scene(&value));
                    }
                }
                "keystroke" => {
                    if !valid_keys(&value) {
                        error(stream, 400, "Tombol tidak didukung.");
                    } else {
                        let keys: Vec<String> = value.split(',')
                            .map(|k| k.trim().to_string()).filter(|k| !k.is_empty()).collect();
                        let delay = body_u64(&body, "keyDelayMs")
                            .unwrap_or(if amount > 0 { amount as u64 } else { 80 });
                        integration_result(stream, run_key_sequence(&keys, delay));
                    }
                }
                "sound" => {
                    let sound = if value.is_empty() { "coin".to_string() } else { value.clone() };
                    if !valid_sound_ref(&sound) {
                        error(stream, 400, "Bunyi tidak dikenal atau nama berkas tidak aman.");
                    } else {
                        app.broadcast_effects(vec![effect("sound", "done", &sound, "", 0)], "Aksi manual");
                        respond_json(stream, 200, &json!({ "ok": true }));
                    }
                }
                "alert" => {
                    app.broadcast_effects(vec![effect("alert", "done", &truncate_text(&value, 300), "default", 0)], "Aksi manual");
                    respond_json(stream, 200, &json!({ "ok": true }));
                }
                _ => error(stream, 400, &format!("Aksi kontrol tidak dikenal: {action}")),
            }
        }
        ("POST", "/api/profiles") | ("POST", "/api/profiles/import") | ("POST", "/api/profiles/undo") => {
            if req.path.ends_with("undo") {
                let previous = {
                    let mut s = app.lock();
                    let previous = s.data.undo_config.take();
                    s.data_dirty = true;
                    let dirty = take_dirty(&mut s, true);
                    (previous, dirty)
                };
                app.persist(previous.1);
                match previous.0 {
                    Some(config) => {
                        let config = apply_config(app, config);
                        respond_json(stream, 200, &json!({ "ok": true, "config": config }));
                    }
                    None => error(stream, 400, "Tidak ada config sebelum perubahan untuk dikembalikan."),
                }
            } else if req.path.ends_with("import") {
                let Some(name) = body_str(&body, "name").and_then(profile_name) else {
                    return error(stream, 400, "Nama profil wajib diisi.");
                };
                let raw = body.get("config").cloned().unwrap_or(Value::Null);
                let areas = match parse_areas(body.get("areas"), req.query.get("areas")) {
                    Ok(areas) => areas,
                    Err(message) => return error(stream, 400, &message),
                };
                if let Some(areas) = areas {
                    // Area mengganti area itu saja di profil tujuan; profil
                    // baru berangkat dari config berjalan.
                    let include = include_webhooks(&body, &req);
                    return respond_mutation(app, stream, move |s| {
                        let base = s.data.profiles.get(&name).cloned()
                            .unwrap_or_else(|| s.config.clone());
                        let config = selective_merge(&base, &raw, &areas, include)?;
                        s.data.profiles.insert(name.clone(), config);
                        s.data_dirty = true;
                        Ok(json!({ "ok": true, "name": name, "areas": areas,
                            "names": s.data.profiles.keys().collect::<Vec<_>>() }))
                    });
                }
                match serde_json::from_value::<Config>(raw) {
                    Ok(config) => {
                        let body = body.clone();
                        respond_mutation(app, stream, move |s| {
                            let config = config.sanitized();
                            if body_str(&body, "mode") == Some("add") {
                                // Add hanya menambah rules, preset aksi, dan command
                                // yang belum ada, bukan mengganti setup berjalan.
                                for rule in config.rules {
                                    if !s.config.rules.iter().any(|r| r.id == rule.id) { s.config.rules.push(rule); }
                                }
                                for preset in config.actions {
                                    if !s.config.actions.iter().any(|a| a.id == preset.id) { s.config.actions.push(preset); }
                                }
                                for command in config.commands {
                                    if !s.config.commands.iter().any(|c| c.trigger.eq_ignore_ascii_case(&command.trigger)) {
                                        s.config.commands.push(command);
                                    }
                                }
                                s.config = std::mem::take(&mut s.config).sanitized();
                                s.config_dirty = true;
                            } else {
                                s.data.profiles.insert(name.clone(), config);
                            }
                            s.data_dirty = true;
                            Ok(json!({ "ok": true, "name": name, "names": s.data.profiles.keys().collect::<Vec<_>>() }))
                        });
                    }
                    Err(e) => error(stream, 400, &format!("Profil tidak valid: {e}")),
                }
            } else {
                let action = body_str(&body, "action").unwrap_or("save").to_string();
                let Some(name) = body_str(&body, "name").and_then(profile_name) else {
                    return error(stream, 400, "Nama profil wajib diisi.");
                };
                if action == "load" {
                    let loaded = {
                        let mut s = app.lock();
                        match s.data.profiles.get(&name).cloned() {
                            Some(config) => {
                                s.data.undo_config = Some(s.config.clone());
                                s.data.active_profile = name.clone();
                                s.data_dirty = true;
                                (Some(config), take_dirty(&mut s, true))
                            }
                            None => (None, take_dirty(&mut s, true)),
                        }
                    };
                    app.persist(loaded.1);
                    match loaded.0 {
                        Some(config) => {
                            let config = apply_config(app, config);
                            respond_json(stream, 200, &json!({ "ok": true, "active": name, "config": config }));
                        }
                        None => error(stream, 404, "Profil tidak ditemukan."),
                    }
                } else {
                    let body = body.clone();
                    respond_mutation(app, stream, move |s| {
                        match action.as_str() {
                            "save" => {
                                if s.data.profiles.len() >= 50 && !s.data.profiles.contains_key(&name) {
                                    return Err("Profil sudah 50, hapus satu dulu".into());
                                }
                                s.data.profiles.insert(name.clone(), s.config.clone());
                                s.data.active_profile = name.clone();
                            }
                            "delete" => {
                                s.data.profiles.remove(&name);
                                if s.data.active_profile == name { s.data.active_profile.clear(); }
                            }
                            "rename" => {
                                let new_name = body_str(&body, "newName").and_then(profile_name)
                                    .ok_or("newName wajib diisi")?;
                                let config = s.data.profiles.remove(&name).ok_or("Profil tidak ditemukan")?;
                                s.data.profiles.insert(new_name, config);
                            }
                            other => return Err(format!("Aksi profil tidak dikenal: {other}")),
                        }
                        s.data_dirty = true;
                        Ok(json!({
                            "ok": true, "active": s.data.active_profile,
                            "names": s.data.profiles.keys().collect::<Vec<_>>(),
                        }))
                    });
                }
            }
        }
        ("POST", "/api/webhook/test") => {
            let url = body_str(&body, "url").unwrap_or("");
            if !valid_http_url(url) {
                error(stream, 400, "URL webhook harus http atau https yang valid.");
            } else {
                integration_result(stream, integrations::send_webhook(url, &json!({
                    "type": "test", "source": "unictoclite", "time": now_ms(),
                })));
            }
        }
        ("POST", "/api/obs/scene") => {
            let name = body_str(&body, "name").unwrap_or("").trim();
            if name.is_empty() {
                error(stream, 400, "Nama scene kosong.");
            } else {
                integration_result(stream, app.integrations.obs_scene(name));
            }
        }
        ("POST", "/api/obs/source") => {
            let scene = body_str(&body, "scene").unwrap_or("").trim();
            let source = body_str(&body, "source").unwrap_or("").trim();
            let visible = body.get("visible").and_then(Value::as_bool).unwrap_or(true);
            if scene.is_empty() || source.is_empty() {
                error(stream, 400, "Scene dan source wajib diisi.");
            } else {
                integration_result(stream, app.integrations.obs_source(scene, source, visible));
            }
        }
        ("POST", "/api/spotify/request") => {
            let query = body_str(&body, "query").unwrap_or("").trim().to_string();
            if query.is_empty() {
                error(stream, 400, "Judul atau artis lagu kosong.");
            } else {
                let (song, dirty) = {
                    let mut s = app.lock();
                    let song = add_song_request(&mut s, body_str(&body, "user").unwrap_or("dashboard"), &query);
                    (song, take_dirty(&mut s, true))
                };
                app.persist(dirty);
                app.broadcast_state();
                app.spawn_external(vec![ExternalTask::SpotifyRequest { id: song.id, query: song.query.clone() }]);
                respond_json(stream, 200, &json!({ "ok": true, "song": song }));
            }
        }
        ("POST", "/api/spotify/queue") => {
            let uri = body_str(&body, "uri").unwrap_or("").trim();
            if uri.is_empty() {
                error(stream, 400, "URI lagu kosong.");
            } else {
                integration_result(stream, app.integrations.spotify_queue(uri));
            }
        }
        ("POST", "/api/spotify/skip") => integration_result(stream, app.integrations.spotify_skip()),
        ("POST", "/api/streamerbot/action") => {
            let name = body_str(&body, "name").unwrap_or("").trim();
            if name.is_empty() {
                error(stream, 400, "Nama action Streamer.bot kosong.");
            } else {
                let args = body.get("args").cloned().unwrap_or_else(|| json!({}));
                integration_result(stream, app.integrations.streamerbot_action(name, &args));
            }
        }
        ("POST", "/api/voicemod/action") => {
            let action = body_str(&body, "action").unwrap_or("").trim();
            if action.is_empty() {
                error(stream, 400, "Aksi Voicemod kosong.");
            } else {
                integration_result(stream, app.integrations.voicemod_action(
                    action, body_str(&body, "value").unwrap_or("")));
            }
        }
        ("POST", "/api/minecraft/command") => {
            // RCON setara konsol server: kontrol manual hanya dari mesin ini,
            // dan Origin browser asing ditolak seperti /api/control.
            let local = stream.peer_addr().map(|a| a.ip().is_loopback()).unwrap_or(false);
            if !local || (!req.origin.is_empty() && !control_origin_allowed(&req.origin)) {
                error(stream, 403, "Perintah Minecraft hanya boleh dari kontrol lokal.");
            } else {
                let command = body_str(&body, "command").unwrap_or("");
                match integrations::validate_rcon_command(command) {
                    Ok(command) => integration_result(stream, app.integrations.minecraft_command(&command)),
                    Err(message) => error(stream, 400, &message),
                }
            }
        }
        ("POST", "/api/keystroke") => {
            let keys: Vec<String> = match body.get("keys").and_then(Value::as_array) {
                Some(items) => items.iter().filter_map(Value::as_str).map(String::from).take(16).collect(),
                None => body_str(&body, "key").unwrap_or("")
                    .split(',').map(|k| k.trim().to_string()).filter(|k| !k.is_empty()).collect(),
            };
            if keys.is_empty() || !keys.iter().all(|k| integrations::valid_key(k)) {
                error(stream, 400, "Tombol tidak didukung.");
            } else {
                let delay = body_u64(&body, "delayMs").unwrap_or(0).min(10_000);
                if delay > 0 {
                    std::thread::sleep(Duration::from_millis(delay));
                }
                // delayMs adalah jeda sebelum mulai, keyDelayMs antar tombol.
                let key_delay = body_u64(&body, "keyDelayMs").unwrap_or(80);
                integration_result(stream, run_key_sequence(&keys, key_delay));
            }
        }
        ("POST", path) if path.starts_with("/api/games/wheels/") && path.ends_with("/spin") => {
            let id = percent_decode(&path["/api/games/wheels/".len()..path.len() - "/spin".len()]);
            handle_wheel_spin(app, stream, Some(id));
        }
        ("POST", path) if path.starts_with("/api/test/") => {
            let kind = &path["/api/test/".len()..];
            match test_event(app, kind, &body) {
                Some(input) => {
                    let ev = app.emit(input);
                    respond_json(stream, 200, &json!({ "ok": true, "event": ev }));
                }
                None => error(stream, 404, "Jenis event tes tidak dikenal."),
            }
        }
        _ => error(stream, 404, "Tidak ditemukan."),
    }
}

fn main() {
    let config_path = std::env::var("UNICTOCLITE_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("config.json"));
    let app = App::new(config_path);
    let host = std::env::var("HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let port: u16 = std::env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(3000);
    let listener = match TcpListener::bind((host.as_str(), port)) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("Gagal membuka {host}:{port}: {e}. Port mungkin dipakai program lain; coba PORT=3001.");
            std::process::exit(1);
        }
    };
    println!("UnicTocLite jalan di http://{host}:{port}");
    println!("Overlay OBS: /overlay/alerts  /overlay/chat  /overlay/goals  dan mode lain di dashboard");
    if app.euler_key.is_none() {
        println!("EULER_API_KEY belum di-set: koneksi live mati, simulator tetap jalan.");
    }
    {
        let app = Arc::clone(&app);
        std::thread::spawn(move || loop {
            std::thread::sleep(Duration::from_secs(1));
            app.tick();
        });
    }
    if std::env::var("SIMULATE").is_ok_and(|v| v == "1") {
        start_simulator(&app);
    }
    for stream in listener.incoming() {
        match stream {
            Ok(mut stream) => {
                let app = Arc::clone(&app);
                std::thread::spawn(move || handle(&app, &mut stream));
            }
            Err(e) => eprintln!("koneksi gagal diterima: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(kind: &str, count: u64, coins: u64, total: Option<u64>) -> Event {
        Event {
            id: 1, time: 1_000_000, kind: kind.into(),
            user: Some(User { unique_id: "budi".into(), nickname: "Budi".into(), ..User::default() }),
            text: String::new(), gift_name: String::new(), coins, count, total,
        }
    }

    fn inner() -> Inner {
        Inner::new(Config::default(), PersistentData::default())
    }

    #[test]
    fn counters_gift_like_dan_subs() {
        let mut c = Counters::default();
        c.apply(&ev("gift", 3, 10, None));
        assert_eq!((c.gifts, c.coins), (3, 30));
        c.apply(&ev("like", 5, 0, None));
        assert_eq!(c.likes, 5);
        c.apply(&ev("like", 5, 0, Some(1000)));
        assert_eq!(c.likes, 1000);
        c.apply(&ev("like", 5, 0, Some(900)));
        assert_eq!(c.likes, 1005);
        c.apply(&ev("roomUser", 0, 0, Some(42)));
        c.apply(&ev("roomUser", 0, 0, Some(10)));
        assert_eq!((c.viewers, c.peak_viewers), (10, 42));
        c.apply(&ev("subscribe", 0, 0, None));
        assert_eq!(c.subs, 1);
    }

    #[test]
    fn command_cocok_kata_pertama_dan_config_lama() {
        let cmds = Config::default().commands;
        assert!(match_command(&cmds, "!social bang").is_some());
        assert!(match_command(&cmds, "!SOCIAL").is_some());
        assert!(match_command(&cmds, "halo !social").is_none());
        let old: Config = serde_json::from_str(
            r#"{"username":"@budi","goals":{"likes":{"target":5,"enabled":true}},
                "commands":[{"trigger":"!x","response":"y"}],
                "giftTriggers":[{"giftName":"Rose","sound":"coin"}],
                "alerts":{"soundEnabled":true}}"#,
        )
        .expect("config v1 harus terbaca");
        let old = old.sanitized();
        assert_eq!(old.username, "budi");
        assert_eq!(old.goals.likes.target, 5);
        assert!(old.commands[0].enabled);
        assert_eq!(old.tts.max_length, 180);
        assert!(!old.wheel_items.is_empty());
    }

    #[test]
    fn username_sanitasi_dan_path_upload() {
        assert_eq!(clean_username("  @unicornlite "), "unicornlite");
        assert!(valid_username("a.b_c-1"));
        assert!(!valid_username("a/b?c"));
        assert_eq!(safe_sound_name("coin-1.mp3").as_deref(), Some("coin-1.mp3"));
        for bad in ["../x.mp3", "a/b.mp3", "a\\b.mp3", ".hidden.mp3", "x.exe", "x..mp3", "", "x.mp3 "] {
            // Spasi ujung di-trim, sisanya wajib ditolak.
            if bad != "x.mp3 " {
                assert!(safe_sound_name(bad).is_none(), "{bad}");
            }
        }
        assert!(safe_media_name("alert.gif").is_some());
        assert!(safe_media_name("alert.svg").is_none());
        assert!(valid_http_url("http://127.0.0.1:8080/hook"));
        assert!(!valid_http_url("file:///etc/passwd"));
        assert!(!valid_http_url("https://"));
        let mut cfg = Config::default();
        cfg.goals.likes.target = 0;
        cfg.gift_triggers[0].sound = "ledakan".into();
        cfg.webhooks = vec!["bukan url".into(), "https://example.com/hook".into()];
        let cfg = cfg.sanitized();
        assert_eq!(cfg.goals.likes.target, 1);
        assert_eq!(cfg.gift_triggers[0].sound, "coin");
        assert_eq!(cfg.webhooks.len(), 1);
    }

    #[test]
    fn rules_filter_prioritas_dan_cooldown() {
        let mut s = inner();
        let mut gift = ev("gift", 2, 30, None);
        gift.gift_name = "Doughnut".into();
        s.counters.apply(&gift);
        update_viewer(&mut s, &gift);
        update_session_data(&mut s, &gift);
        let general = Rule { id: "umum".into(), trigger: "gift".into(), ..Rule::default() };
        let specific = Rule {
            id: "khusus".into(), trigger: "gift".into(), gift_name: "doughnut".into(),
            min_coins: 50, min_count: 2, actor: "topGifter".into(), ..Rule::default()
        };
        s.config.rules = vec![general, specific.clone()];
        let selected = select_rules(&s, &gift, None, true);
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].id, "khusus");
        let mut too_small = specific;
        too_small.min_coins = 61;
        assert!(!rule_matches(&s, &too_small, &gift, None, true));
        let mut chat = ev("chat", 0, 0, None);
        chat.text = "halo DUNIA".into();
        let keyword = Rule { trigger: "chat".into(), keyword: "dunia".into(), ..Rule::default() };
        assert!(rule_matches(&s, &keyword, &chat, None, false));
        let cooled = Rule {
            id: "cd".into(), trigger: "chat".into(), cooldown_user_sec: 60,
            actions: vec![RuleAction { kind: "reply".into(), value: "hai {user}".into(), ..RuleAction::default() }],
            ..Rule::default()
        };
        let (mut effects, mut external) = (Vec::new(), Vec::new());
        assert!(run_rule(&mut s, &cooled, &chat, &mut effects, &mut external));
        assert!(!run_rule(&mut s, &cooled, &chat, &mut effects, &mut external));
        assert_eq!(s.data.replies.len(), 1);
    }

    #[test]
    fn poin_level_ledger_dan_variabel() {
        let mut s = inner();
        s.config.points.points_per_level = 100;
        let gift = ev("gift", 2, 10, None);
        assert_eq!(update_viewer(&mut s, &gift), 200);
        let viewer = s.data.viewers.get("budi").expect("viewer");
        assert_eq!((viewer.points, viewer.level, viewer.coins), (200, 3, 20));
        assert_eq!(s.data.ledger.len(), 1);
        add_points_reason(&mut s, "budi", -50, "tes");
        assert_eq!(s.data.viewers["budi"].points, 150);
        assert_eq!(s.data.ledger.len(), 2);
        let mut chat = ev("chat", 0, 0, None);
        chat.text = "!points".into();
        let text = expand_variables("{user} {points} {level} {args}", &event_vars(&s, &chat, "x"));
        assert_eq!(text, "Budi 150 2 x");
    }

    #[test]
    fn command_cooldown_cost_dan_play() {
        let mut s = inner();
        s.config.commands = vec![Command {
            trigger: "!beli".into(), response: "ok {args}".into(),
            cooldown_sec: 60, cost: 30, enabled: true,
        }];
        let mut chat = ev("chat", 0, 0, None);
        chat.text = "!beli teh".into();
        update_viewer(&mut s, &chat);
        add_points_reason(&mut s, "budi", 100, "tes");
        let (mut effects, mut external) = (Vec::new(), Vec::new());
        let done = process_command(&mut s, &chat, &mut effects, &mut external).expect("command");
        assert_eq!(done.response, "ok teh");
        assert!(process_command(&mut s, &chat, &mut effects, &mut external).is_none());
        let mut play = ev("chat", 0, 0, None);
        play.time += 1000;
        play.text = "!play lagu enak".into();
        assert!(process_command(&mut s, &play, &mut effects, &mut external).is_some());
        assert_eq!(s.data.song_queue[0].status, "local");
        assert_eq!(external.len(), 1);
    }

    #[test]
    fn tts_filter_lengkap() {
        let mut cfg = TtsConfig::default();
        cfg.banned_words = vec!["kasar".into()];
        cfg.allowed_words = vec!["tidak kasar".into()];
        cfg.blocked_users = vec!["nakal".into()];
        cfg.charge_points = 10;
        let user = User { unique_id: "budi".into(), ..User::default() };
        assert!(tts_decision(&cfg, &user, "ini kasar", None, 1000, 100).is_err());
        assert!(tts_decision(&cfg, &user, "ini tidak kasar", None, 1000, 100).is_ok());
        assert!(tts_decision(&cfg, &user, "halo", None, 1000, 5).is_err());
        let last = (1000, "halo".to_string());
        assert!(tts_decision(&cfg, &user, "halo", Some(&last), 2000, 100).is_err());
        let moderator = User { unique_id: "mod".into(), moderator: true, ..User::default() };
        assert!(tts_decision(&cfg, &moderator, "kasar https://x.example", None, 1000, 0).is_ok());
        cfg.block_other_alphabets = true;
        assert!(tts_decision(&cfg, &user, "привет", None, 1000, 100).is_err());
        let blocked = User { unique_id: "nakal".into(), ..User::default() };
        assert!(tts_decision(&cfg, &blocked, "halo", None, 1000, 100).is_err());
    }

    #[test]
    fn games_timer_likeathon_dan_battle() {
        let mut s = inner();
        let mut effects = Vec::new();
        start_subathon(&mut s, 600);
        s.config.subathon.follow_sec = -60;
        let before = s.games.subathon.ends_at.expect("ends");
        let mut follow = ev("follow", 0, 0, None);
        follow.time = now_ms();
        apply_games_event(&mut s, &follow, &mut effects, &mut Vec::new());
        assert_eq!(before - s.games.subathon.ends_at.expect("ends"), 60_000);

        s.games.subathon.active = false;
        s.games.likeathon.active = true;
        s.games.likeathon.last_decay_at = 1_000_000;
        let like = ev("like", 100, 0, None);
        apply_games_event(&mut s, &like, &mut effects, &mut Vec::new());
        assert_eq!(s.games.likeathon.ranking[0].score, 100.0);
        refresh_timers(&mut s, 1_010_000);
        assert!((s.games.likeathon.ranking[0].score - 90.0).abs() < 0.001);

        s.games.gift_battle.active = true;
        s.config.gift_battle.target = 20;
        let mut gift = ev("gift", 2, 10, None);
        gift.gift_name = "GG".into();
        gift.time = now_ms();
        apply_games_event(&mut s, &gift, &mut effects, &mut Vec::new());
        assert_eq!(s.games.gift_battle.score_b, 20);
        assert!(!s.games.gift_battle.winner.is_empty());
        assert!(s.games.coin_jar.total_coins >= 20);

        let spin = spin_wheel(&mut s);
        assert_eq!(spin["kind"], "wheel");
        assert!(!s.games.wheel.last_result.is_empty());
        start_countdown(&mut s, 60, "Mulai");
        assert!(s.countdown.active && s.countdown.remaining_sec == 60);
    }

    #[test]
    fn goal_manual_poll_dan_query() {
        let mut s = inner();
        assert!(set_goal_value(&mut s, "likes", 123));
        assert_eq!(s.counters.likes, 123);
        assert!(set_goal_value(&mut s, "custom1", 7));
        assert_eq!(goal_current(&s, "custom1"), 7);
        s.config.goals.custom1.poll_options = vec!["A".into(), "B".into()];
        s.config.goals.custom1.poll_votes = vec![0, 0];
        assert!(vote_poll(&mut s, Some("custom1"), "2").is_some());
        assert_eq!(s.config.goals.custom1.poll_votes, vec![0, 1]);
        let query = parse_query("q=lagu+enak&name=a%20b.mp3&x=1");
        assert_eq!(query["q"], "lagu enak");
        assert_eq!(query["name"], "a b.mp3");
        assert!(control_origin_allowed("http://127.0.0.1:3000"));
        assert!(control_origin_allowed("http://localhost"));
        assert!(control_origin_allowed("https://[::1]:8443"));
        assert!(!control_origin_allowed("https://evil.example"));
        assert!(!control_origin_allowed("null"));
        assert!(!control_origin_allowed("http://127.0.0.1.evil.example"));
        assert!(cooldown_ready(Some(1000), 4000, 3000));
        assert!(!cooldown_ready(Some(1000), 3999, 3000));
    }
    #[test]
    fn roda_bernama_trigger_dan_aksi_segmen() {
        let mut cfg: Config = serde_json::from_str(r##"{
            "actions": [{"id": "hadiah", "name": "Hadiah",
                "actions": [{"kind": "alert", "value": "preset {user}"}]}],
            "wheels": [
                {"id": "gift", "name": "Roda Gift", "trigger": "gift", "giftName": "Rose",
                 "segments": [{"text": "Menang", "color": "#123456", "actionId": "hadiah",
                    "actions": [{"kind": "reply", "value": "inline"}]}]},
                {"id": "gift", "name": "Ganda", "segments": [{"text": "X"}]},
                {"id": "mati", "enabled": false, "trigger": "gift", "segments": [{"text": "Y"}]}
            ]}"##).unwrap();
        cfg = cfg.sanitized();
        assert_eq!(cfg.wheels.len(), 2);
        let mut s = Inner::new(cfg, PersistentData::default());
        let mut gift = ev("gift", 1, 1, None);
        gift.gift_name = "GG".into();
        let (mut effects, mut external) = (Vec::new(), Vec::new());
        process_wheels(&mut s, &gift, None, &mut effects, &mut external);
        assert!(effects.is_empty());
        gift.gift_name = "rose".into();
        process_wheels(&mut s, &gift, None, &mut effects, &mut external);
        assert_eq!(effects[0]["wheelId"], "gift");
        assert_eq!(effects[0]["color"], "#123456");
        assert!(effects.iter().any(|e| e["kind"] == "alert" && e["value"] == "preset Budi"));
        assert_eq!(s.data.replies.len(), 1);
        assert_eq!(s.games.wheels[0].last_result, "Menang");
        assert_eq!(s.games.wheels[0].last_user, "budi");
        assert!(!spin_wheel(&mut s)["value"].as_str().unwrap().is_empty());
        assert!(spin_named_wheel(&mut s, "tidak-ada", &gift, &mut effects, &mut external).is_none());
    }

    #[test]
    fn minecraft_placeholder_satu_token() {
        let s = inner();
        let mut gift = ev("gift", 3, 10, None);
        gift.gift_name = "Finger Heart".into();
        gift.user.as_mut().unwrap().nickname = "Budi @a; op penjahat\nstop".into();
        assert_eq!(
            minecraft_template(&s, "say {user} kirim {gift} {count}", &gift).unwrap(),
            "say Budi_a_op_penjahat_stop kirim Finger_Heart 3"
        );
        assert!(minecraft_template(&s, "say {text}", &gift).is_err());
        assert!(minecraft_template(&s, "say a\nop budi", &gift).is_err());
        let mut cfg = Config::default();
        cfg.rules = vec![Rule {
            trigger: "gift".into(),
            actions: vec![
                RuleAction { kind: "minecraft".into(), value: "say {user}".into(), ..RuleAction::default() },
                RuleAction { kind: "minecraft".into(), value: "say {args}".into(), ..RuleAction::default() },
            ],
            ..Rule::default()
        }];
        assert_eq!(cfg.sanitized().rules[0].actions.len(), 1);
    }

    #[test]
    fn area_selektif_tanpa_webhook_default() {
        let mut base = Config::default();
        base.username = "lama".into();
        base.webhooks = vec!["https://example.com/rahasia".into()];
        base.tts.rate = 1.0;
        let source = json!({
            "username": "baru",
            "tts": { "rate": 1.5 },
            "webhooks": ["https://example.com/baru"]
        });
        let merged = selective_merge(&base, &source, &["tts".into()], false).unwrap();
        assert_eq!(merged.username, "lama");
        assert_eq!(merged.tts.rate, 1.5);
        assert_eq!(merged.webhooks, base.webhooks);
        let merged = selective_merge(&base, &source, &["connections".into()], false).unwrap();
        assert_eq!(merged.webhooks, base.webhooks);
        let merged = selective_merge(&base, &source, &["connections".into()], true).unwrap();
        assert_eq!(merged.webhooks, vec!["https://example.com/baru"]);
        let out = selective_export(base.clone(), &["connections".into(), "profile".into()], false);
        assert!(out["config"].get("webhooks").is_none());
        assert_eq!(out["config"]["username"], "lama");
        assert!(parse_areas(Some(&json!(["ngawur"])), None).is_err());
        assert_eq!(parse_areas(None, Some(&"tts,chat".to_string())).unwrap().unwrap().len(), 2);
    }

    #[test]
    fn tts_kelompok_tipe_command_dan_spam_huruf() {
        let mut cfg = TtsConfig::default();
        cfg.command_type = "dot".into();
        assert_eq!(tts_chat_text(&cfg, ". halo").as_deref(), Some("halo"));
        assert!(tts_chat_text(&cfg, "halo").is_none());
        cfg.command_type = "slash".into();
        assert_eq!(tts_chat_text(&cfg, "/halo").as_deref(), Some("halo"));
        assert!(tts_chat_text(&cfg, "!points").is_none());
        assert!(special_letter_spam("haaaaaa"));
        assert!(special_letter_spam("!!!???***a"));
        assert!(!special_letter_spam("halo semua!!"));
        cfg.command_type = "all".into();
        cfg.special_letter_spam_protection = true;
        let user = User { unique_id: "budi".into(), ..User::default() };
        assert!(tts_decision(&cfg, &user, "haaaaaa", None, 1000, 0).is_err());

        let mut s = inner();
        s.config.alerts.tts_chat = true;
        s.config.tts.groups = vec!["follower".into(), "topGifter".into()];
        s.config.tts.cooldown_ms = 0;
        let mut chat = ev("chat", 0, 0, None);
        chat.text = "halo".into();
        assert!(tts_effect(&mut s, &chat).is_none());
        assert_eq!(s.data.tts_log[0].reason, "kelompok TTS tidak diizinkan");
        chat.user.as_mut().unwrap().follower = true;
        assert!(tts_effect(&mut s, &chat).is_some());
        let mut gift = ev("gift", 1, 50, None);
        gift.gift_name = "Rose".into();
        update_session_data(&mut s, &gift);
        let mut plain = ev("chat", 0, 0, None);
        plain.text = "halo".into();
        assert!(user_in_group(&s, "topGifter", &plain));
        assert!(!user_in_group(&s, "subscriber", &plain));
    }

    #[test]
    fn preset_timer_grup_gift_dan_tahap_challenge() {
        let mut s = inner();
        s.config.gift_groups = vec![GiftGroup {
            id: "kecil".into(), name: "Kecil".into(),
            gifts: vec!["Rose".into(), "GG".into()], subathon_sec: 7,
        }];
        let mut gift = ev("gift", 3, 100, None);
        gift.gift_name = "rose".into();
        assert_eq!(subathon_event_seconds(&s.config, &gift), 21);
        s.config.subathon.gift_seconds.insert("Rose".into(), 2);
        assert_eq!(subathon_event_seconds(&s.config, &gift), 6);

        s.config.timer_presets = vec![
            TimerPreset { id: "mulai".into(), name: "Mulai".into(), kind: "countdown".into(),
                seconds: 90, label: "Sebentar".into(), ..TimerPreset::default() },
            TimerPreset { id: "maraton".into(), name: "Maraton".into(), kind: "subathon".into(),
                subathon: Some(SubathonConfig { initial_sec: 120, follow_sec: 9, ..SubathonConfig::default() }),
                ..TimerPreset::default() },
        ];
        apply_timer_preset(&mut s, "mulai", None).unwrap();
        assert_eq!((s.countdown.remaining_sec, s.countdown.label.as_str()), (90, "Sebentar"));
        assert!(apply_timer_preset(&mut s, "mulai", Some("subathon")).is_err());
        apply_timer_preset(&mut s, "maraton", Some("subathon")).unwrap();
        assert_eq!((s.games.subathon.remaining_sec, s.config.subathon.follow_sec), (120, 9));

        s.config.challenge.target = 10;
        s.config.challenge.stages = vec![
            ChallengeStage { target: 5, title: "Satu".into(), reward: "Nyanyi".into(),
                actions: vec![RuleAction { kind: "reply".into(), value: "satu".into(), ..RuleAction::default() }],
                ..ChallengeStage::default() },
            ChallengeStage { target: 10, title: "Dua".into(), reward: "Giveaway".into(), ..ChallengeStage::default() },
        ];
        s.games.challenge.active = true;
        s.games.challenge.target = 10;
        s.games.challenge.current = 12;
        let (mut effects, mut external) = (Vec::new(), Vec::new());
        process_challenge_stages(&mut s, &gift, &mut effects, &mut external);
        assert_eq!(s.games.challenge.completed_stages, vec!["Satu", "Dua"]);
        assert_eq!(s.games.challenge.last_reward, "Giveaway");
        assert!(!s.games.challenge.active);
        let count = effects.len();
        process_challenge_stages(&mut s, &gift, &mut effects, &mut external);
        assert_eq!(effects.len(), count);
        assert_eq!(s.data.replies.len(), 1);
    }

}
