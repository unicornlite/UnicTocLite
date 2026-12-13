"use strict";

// Plugin Stream Deck lokal UnicToc. Stream Deck membuka plugin.html lalu
// memanggil connectElgatoStreamDeckSocket dengan port WebSocket-nya sendiri.
// Tiap keyDown diterjemahkan jadi satu POST ke UnicToc di komputer yang sama.
// Tidak ada secret di sini, dan tidak ada tujuan selain 127.0.0.1.

const UNICTOC = "http://127.0.0.1:3000";

const ACTIONS = {
  "com.unictoc.control.spin": { action: "spin" },
  "com.unictoc.control.simulate-start": { action: "simulateStart" },
  "com.unictoc.control.simulate-stop": { action: "simulateStop" },
  "com.unictoc.control.reset": { action: "reset" },
  "com.unictoc.control.subathon-add": { action: "subathonAdd", amount: 60 },
  "com.unictoc.control.countdown-start": { action: "countdownStart" },
};

let socket = null;

function connectElgatoStreamDeckSocket(port, pluginUUID, registerEvent) {
  socket = new WebSocket("ws://127.0.0.1:" + port);
  socket.onopen = () => {
    socket.send(JSON.stringify({ event: registerEvent, uuid: pluginUUID }));
  };
  socket.onmessage = (event) => {
    let message;
    try {
      message = JSON.parse(event.data);
    } catch {
      return;
    }
    if (message.event !== "keyDown") return;
    const command = ACTIONS[message.action];
    if (!command) return;
    const body = { ...command };
    // Settings tombol boleh menimpa angka dan teks bila kelak ada editornya.
    const settings = (message.payload && message.payload.settings) || {};
    if (Number.isFinite(settings.amount)) body.amount = settings.amount;
    if (typeof settings.value === "string" && settings.value) body.value = settings.value;
    kirim(body, message.context);
  };
}

async function kirim(body, context) {
  const stop = new AbortController();
  const timer = setTimeout(() => stop.abort(), 3000);
  try {
    const res = await fetch(UNICTOC + "/api/control", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
      signal: stop.signal,
    });
    if (!res.ok) throw new Error("HTTP " + res.status);
    balas("showOk", context);
  } catch {
    // UnicToc mati, port beda, atau perintah ditolak: tombol berkedip alert.
    balas("showAlert", context);
  } finally {
    clearTimeout(timer);
  }
}

function balas(event, context) {
  if (socket && socket.readyState === WebSocket.OPEN && context) {
    socket.send(JSON.stringify({ event, context }));
  }
}
