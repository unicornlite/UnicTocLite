// Koneksi TikTok LIVE lewat WebSocket terkelola Euler Stream.
//
// Dokumentasi Euler Stream yang dipakai:
// wss://ws.eulerstream.com dengan query uniqueId + apiKey (atau jwtKey),
// features.rawMessages=false berarti parsed JSON, features.bundleEvents bisa
// dimatikan, dan tipe pesan 1:1 dengan tiktok-live-connector.
// Yang TIDAK terdokumentasi persis: envelope JSON-nya. Karena itu parser di
// bawah defensif (beberapa bentuk envelope dan nama field yang masuk akal)
// dan jalur ini BELUM teruji live: belum ada API key saat dibangun.
// Uji pertama dengan key milik user mungkin perlu penyesuaian kecil di sini.

use crate::{App, EventInput, User};
use serde_json::Value;
use tungstenite::Message;

fn percent_encode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

fn close_reason(code: u16) -> &'static str {
    match code {
        1000 => "Koneksi ditutup normal.",
        4005 => "Stream berakhir.",
        4006 => "Tidak ada pesan dalam batas waktu, koneksi ditutup Euler.",
        4400 => "Parameter koneksi tidak valid (username atau key).",
        4401 => "API key Euler tidak valid.",
        4403 => "Key tidak punya akses ke kreator ini.",
        4404 => "Streamer sedang tidak live.",
        4429 => "Terlalu banyak koneksi atau terlalu cepat menyambung. Tunggu sebentar.",
        4500 => "TikTok menutup koneksi tiba-tiba.",
        4555 => "Batas umur koneksi 8 jam tercapai. Hubungkan ulang.",
        4556 | 4557 => "Euler gagal mengambil data room TikTok.",
        _ => "Koneksi Euler ditutup.",
    }
}

pub fn run(app: &App, username: &str, key: &str, generation: u64) {
    // Key hanya ada di URL koneksi ini; jangan pernah di-log.
    let url = format!(
        "wss://ws.eulerstream.com?uniqueId={}&apiKey={}&features.rawMessages=false&features.bundleEvents=false",
        percent_encode(username),
        percent_encode(key)
    );
    let mut socket = match tungstenite::connect(&url) {
        Ok((socket, _)) => socket,
        Err(e) => {
            if app.is_current(generation) {
                app.set_status("error", &format!("Gagal menyambung ke Euler Stream: {e}"));
            }
            return;
        }
    };
    if !app.is_current(generation) {
        return;
    }
    app.set_status("connected", "");
    app.emit_if(
        generation,
        EventInput {
            kind: "system",
            text: format!("Terhubung ke @{username} lewat Euler Stream."),
            ..Default::default()
        },
    );

    let mut warned_binary = false;
    loop {
        if !app.is_current(generation) {
            let _ = socket.close(None);
            return;
        }
        match socket.read() {
            Ok(Message::Text(text)) => {
                if let Ok(value) = serde_json::from_str::<Value>(&text) {
                    for input in parse_message(&value) {
                        app.emit_if(generation, input);
                    }
                }
            }
            Ok(Message::Binary(bytes)) => {
                match std::str::from_utf8(&bytes)
                    .ok()
                    .and_then(|t| serde_json::from_str::<Value>(t).ok())
                {
                    Some(value) => {
                        for input in parse_message(&value) {
                            app.emit_if(generation, input);
                        }
                    }
                    None if !warned_binary => {
                        warned_binary = true;
                        app.emit_if(
                            generation,
                            EventInput {
                                kind: "system",
                                text: "Euler mengirim frame biner (protobuf), bukan JSON. Parser v1 belum mendukungnya; laporkan ini supaya parser disesuaikan.".into(),
                                ..Default::default()
                            },
                        );
                    }
                    None => {}
                }
            }
            Ok(Message::Ping(data)) => {
                let _ = socket.send(Message::Pong(data));
            }
            Ok(Message::Close(frame)) => {
                if app.is_current(generation) {
                    let code: u16 = frame.map(|f| f.code.into()).unwrap_or(1000);
                    let status = if code == 4005 || code == 1000 { "disconnected" } else { "error" };
                    app.set_status(status, close_reason(code));
                }
                return;
            }
            Ok(_) => {}
            Err(e) => {
                if app.is_current(generation) {
                    app.set_status("error", &format!("Koneksi Euler terputus: {e}"));
                }
                return;
            }
        }
    }
}

// ---------- Parser defensif ----------

fn get_str<'a>(v: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter().find_map(|k| v.get(*k).and_then(Value::as_str)).filter(|s| !s.is_empty())
}

fn get_u64(v: &Value, keys: &[&str]) -> Option<u64> {
    keys.iter().find_map(|k| {
        let x = v.get(*k)?;
        x.as_u64()
            .or_else(|| x.as_i64().and_then(|n| u64::try_from(n).ok()))
            .or_else(|| x.as_str().and_then(|s| s.parse().ok()))
    })
}

fn get_bool(v: &Value, keys: &[&str]) -> bool {
    keys.iter().any(|k| {
        matches!(v.get(*k), Some(Value::Bool(true)))
            || v.get(*k).and_then(Value::as_u64).map(|n| n != 0).unwrap_or(false)
    })
}

fn parse_user(data: &Value) -> Option<User> {
    let u = data.get("user").unwrap_or(data);
    let unique_id = get_str(u, &["uniqueId", "unique_id", "displayId", "display_id"])?;
    // Peran tidak terdokumentasi persis, jadi baca nama field yang masuk akal
    // dari user maupun pembungkus event, tanpa mengarang bila tidak ada.
    let role = |keys: &[&str]| get_bool(u, keys) || get_bool(data, keys);
    Some(User {
        unique_id: unique_id.to_string(),
        nickname: get_str(u, &["nickname", "nickName", "nick_name"])
            .unwrap_or(unique_id)
            .to_string(),
        avatar: get_str(u, &["profilePictureUrl", "profile_picture_url", "avatar"])
            .unwrap_or("")
            .to_string(),
        moderator: role(&["isModerator", "moderator", "is_moderator", "isAdmin"]),
        subscriber: role(&[
            "isSubscriber", "subscriber", "is_subscriber", "isSuperFan", "superFan",
            "isFanClubMember", "isTeamMember",
        ]),
        follower: role(&["isFollower", "follower", "is_follower", "isFollowing"]),
    })
}

/// Satu frame bisa berisi satu event, bundle array, atau room info (diabaikan).
pub fn parse_message(value: &Value) -> Vec<EventInput> {
    if let Some(items) = value.as_array() {
        return items.iter().flat_map(parse_message).collect();
    }
    for key in ["messages", "events"] {
        if let Some(items) = value.get(key).and_then(Value::as_array) {
            return items.iter().flat_map(parse_message).collect();
        }
    }
    // Envelope {event|type|name, data|payload|message} atau {WebcastXMessage: {...}}
    let (name, data) = match get_str(value, &["event", "type", "name", "eventType", "messageType"]) {
        Some(name) => {
            let data = ["data", "payload", "message"]
                .iter()
                .find_map(|k| value.get(*k))
                .unwrap_or(value);
            (name.to_string(), data)
        }
        None => match value
            .as_object()
            .and_then(|o| o.iter().find(|(k, v)| k.contains("Message") && v.is_object()))
        {
            Some((k, v)) => (k.clone(), v),
            None => return Vec::new(), // room info / pesan tak dikenal
        },
    };
    parse_event(&name, data).into_iter().collect()
}

fn parse_event(name: &str, data: &Value) -> Option<EventInput> {
    let n = name.to_ascii_lowercase();
    let user = parse_user(data);
    let base = |kind| EventInput { kind, user: user.clone(), ..Default::default() };
    if n.contains("chat") {
        Some(EventInput {
            text: get_str(data, &["comment", "text", "content"]).unwrap_or("").to_string(),
            ..base("chat")
        })
    } else if n.contains("gift") {
        // Gift streak dikirim berkali-kali; hanya hitung saat streak berakhir.
        if data.get("repeatEnd").and_then(Value::as_bool) == Some(false) {
            return None;
        }
        let gift = data
            .get("extendedGiftInfo")
            .or_else(|| data.get("giftDetails"))
            .or_else(|| data.get("gift"))
            .unwrap_or(data);
        let gift_name = get_str(gift, &["name", "giftName", "gift_name"])
            .or_else(|| get_str(data, &["giftName"]))
            .map(String::from)
            .unwrap_or_else(|| match get_u64(data, &["giftId", "gift_id"]) {
                Some(id) => format!("Gift #{id}"),
                None => "Gift".to_string(),
            });
        Some(EventInput {
            gift_name,
            coins: get_u64(gift, &["diamondCount", "diamond_count", "cost", "coins"])
                .or_else(|| get_u64(data, &["diamondCount", "coins"]))
                .unwrap_or(0),
            count: get_u64(data, &["repeatCount", "repeat_count", "count"]).unwrap_or(1).max(1),
            ..base("gift")
        })
    } else if n.contains("like") {
        Some(EventInput {
            count: get_u64(data, &["likeCount", "like_count", "count"]).unwrap_or(1).max(1),
            total: get_u64(data, &["totalLikeCount", "total_like_count", "total"]),
            ..base("like")
        })
    } else if n.contains("subscri") || n.contains("superfan") || n.contains("subnotify") {
        Some(base("subscribe"))
    } else if n.contains("follow") {
        Some(base("follow"))
    } else if n.contains("share") {
        Some(base("share"))
    } else if n.contains("social") {
        // WebcastSocialMessage: follow/share dibedakan dari isi displayText/action.
        let hint = ["displayText", "action", "common"]
            .iter()
            .filter_map(|k| data.get(*k))
            .map(Value::to_string)
            .collect::<String>()
            .to_ascii_lowercase();
        if hint.contains("subscri") || hint.contains("super fan") {
            Some(base("subscribe"))
        } else if hint.contains("follow") {
            Some(base("follow"))
        } else if hint.contains("share") {
            Some(base("share"))
        } else {
            None
        }
    } else if n.contains("member") || n.contains("join") {
        Some(base("member"))
    } else if n.contains("roomuser") || n.contains("room_user") || n.contains("roomupdate") {
        get_u64(data, &["viewerCount", "viewer_count", "total", "totalUser", "userCount"])
            .map(|total| EventInput { kind: "roomUser", total: Some(total), ..Default::default() })
    } else if n.contains("streamend") || n.contains("stream_end") {
        Some(EventInput { kind: "system", text: "Stream berakhir.".into(), ..Default::default() })
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn envelope_event_data() {
        let out = parse_message(&json!({
            "event": "chat",
            "data": { "user": { "uniqueId": "budi", "nickname": "Budi" }, "comment": "halo" }
        }));
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].kind, "chat");
        assert_eq!(out[0].text, "halo");
        assert_eq!(out[0].user.as_ref().unwrap().unique_id, "budi");
    }

    #[test]
    fn bundle_dan_tipe_webcast() {
        let out = parse_message(&json!([
            { "type": "WebcastGiftMessage", "data": {
                "user": { "uniqueId": "siti" }, "giftId": 5655, "repeatCount": 3,
                "repeatEnd": true, "giftDetails": { "giftName": "Rose", "diamondCount": 1 } } },
            { "type": "WebcastLikeMessage", "data": {
                "user": { "uniqueId": "eko" }, "likeCount": 10, "totalLikeCount": "5000" } },
            { "type": "WebcastGiftMessage", "data": { "repeatEnd": false, "giftId": 1 } },
            { "roomInfo": { "id": "123" } }
        ]));
        assert_eq!(out.len(), 2);
        assert_eq!((out[0].kind, out[0].gift_name.as_str(), out[0].count), ("gift", "Rose", 3));
        assert_eq!(out[1].total, Some(5000));
    }

    #[test]
    fn subscribe_dan_peran() {
        let out = parse_message(&json!({
            "event": "subscribe",
            "data": { "user": { "uniqueId": "siti", "isModerator": true, "isSuperFan": true } }
        }));
        assert_eq!(out[0].kind, "subscribe");
        let user = out[0].user.as_ref().unwrap();
        assert!(user.moderator && user.subscriber);
    }

    #[test]
    fn encode_dan_close() {
        assert_eq!(percent_encode("a b@c"), "a%20b%40c");
        assert!(close_reason(4404).contains("tidak live"));
    }
}
