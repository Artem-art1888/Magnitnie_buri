const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const DATA_FILE = path.join(__dirname, 'data.json');
const MESSAGE_TTL_MS = 24 * 60 * 60 * 1000; // 24 часа

// ---------- Хранилище ----------
let data = { users: {}, messages: [], mutes: {} };
if (fs.existsSync(DATA_FILE)) {
  try {
    data = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    data.users = data.users || {};
    data.messages = data.messages || [];
    data.mutes = data.mutes || {};
  } catch (e) { console.error('Ошибка чтения data.json', e); }
}
function save() {
  fs.writeFileSync(DATA_FILE, JSON.stringify(data, null, 2));
}
function hash(pw) {
  return crypto.createHash('sha256').update(pw + 'salt_green_chat').digest('hex');
}

// ---------- Автоудаление старых сообщений ----------
function cleanupOldMessages() {
  const cutoff = Date.now() - MESSAGE_TTL_MS;
  const before = data.messages.length;
  data.messages = data.messages.filter(m => m.timestamp >= cutoff);
  if (data.messages.length !== before) {
    save();
    io.emit('messagesCleaned');
  }
}

// ---------- Сессии (в памяти) ----------
const sessions = {};

// ---------- Express ----------
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

function getIP(req) {
  const fwd = (req.headers['x-forwarded-for'] || '').split(',')[0].trim();
  return fwd || req.socket.remoteAddress || 'unknown';
}

// Регистрация
app.post('/api/register', (req, res) => {
  const { username, password } = req.body || {};
  const name = String(username || '').trim();
  if (!name || !password) return res.json({ ok: false, error: 'Заполните все поля' });
  if (name.length > 20) return res.json({ ok: false, error: 'Никнейм до 20 символов' });
  if (name.toLowerCase() === 'artem') return res.json({ ok: false, error: 'Это имя занято' });
  if (data.users[name]) return res.json({ ok: false, error: 'Пользователь уже существует' });
  if (String(password).length < 3) return res.json({ ok: false, error: 'Пароль слишком короткий' });

  data.users[name] = { password: hash(password), createdAt: Date.now() };
  save();
  const token = crypto.randomBytes(24).toString('hex');
  sessions[token] = { username: name, isAdmin: false, ip: getIP(req) };
  res.json({ ok: true, token, username: name, isAdmin: false });
});

// Вход
app.post('/api/login', (req, res) => {
  const { username, password } = req.body || {};
  const name = String(username || '').trim();

  if (name === 'Artem' && password === '1739') {
    const token = crypto.randomBytes(24).toString('hex');
    sessions[token] = { username: 'Artem', isAdmin: true, ip: getIP(req) };
    return res.json({ ok: true, token, username: 'Artem', isAdmin: true });
  }

  const u = data.users[name];
  if (!u || u.password !== hash(String(password || ''))) {
    return res.json({ ok: false, error: 'Неверный логин или пароль' });
  }
  const token = crypto.randomBytes(24).toString('hex');
  sessions[token] = { username: name, isAdmin: false, ip: getIP(req) };
  res.json({ ok: true, token, username: name, isAdmin: false });
});

// Инкогнито
app.post('/api/incognito', (req, res) => {
  const { username } = req.body || {};
  const name = String(username || '').trim();
  if (!name) return res.json({ ok: false, error: 'Введите никнейм' });
  if (name.length > 20) return res.json({ ok: false, error: 'Никнейм до 20 символов' });
  if (name.toLowerCase() === 'artem') return res.json({ ok: false, error: 'Это имя занято' });

  const token = crypto.randomBytes(24).toString('hex');
  sessions[token] = { username: name, isAdmin: false, ip: getIP(req), incognito: true };
  res.json({ ok: true, token, username: name, isAdmin: false });
});

// ---------- Socket.IO ----------
io.use((socket, next) => {
  const token = socket.handshake.auth?.token;
  if (!token || !sessions[token]) return next(new Error('unauthorized'));
  socket.session = sessions[token];
  socket.username = sessions[token].username;
  socket.isAdmin = sessions[token].isAdmin;
  socket.userIp = sessions[token].ip;
  next();
});

function sanitize(msg, isAdmin) {
  if (isAdmin) return msg;
  const { ip, ...rest } = msg;
  return rest;
}

// Рассылка счётчика онлайна всем
function broadcastOnline() {
  io.emit('online', io.engine.clientsCount);
}

io.on('connection', (socket) => {
  // Убираем старые сообщения сразу при подключении
  cleanupOldMessages();

  const mute = data.mutes[socket.userIp];
  const mutedUntil = (mute && mute.until > Date.now()) ? mute.until : null;

  socket.emit('init', {
    messages: data.messages.map(m => sanitize(m, socket.isAdmin)),
    isAdmin: socket.isAdmin,
    username: socket.username,
    mutedUntil
  });

  // Обновляем счётчик онлайна для всех
  broadcastOnline();

  socket.on('disconnect', () => {
    broadcastOnline();
  });

  // Отправка сообщения
  socket.on('sendMessage', (text) => {
    if (typeof text !== 'string') return;
    text = text.trim();
    if (!text || text.length > 500) return;

    if (!socket.isAdmin) {
      const muteNow = data.mutes[socket.userIp];
      if (muteNow && muteNow.until > Date.now()) {
        socket.emit('muted', { until: muteNow.until });
        return;
      }
    }

    // Убираем старые сообщения перед добавлением нового
    cleanupOldMessages();

    const msg = {
      id: crypto.randomBytes(8).toString('hex'),
      user: socket.username,
      text,
      timestamp: Date.now(),
      pinned: false,
      ip: socket.userIp
    };
    data.messages.push(msg);
    if (data.messages.length > 500) data.messages = data.messages.slice(-500);
    save();

    io.sockets.sockets.forEach(s => {
      s.emit('newMessage', sanitize(msg, s.isAdmin));
    });
  });

  // Удаление (только админ)
  socket.on('deleteMessage', (id) => {
    if (!socket.isAdmin) return;
    const before = data.messages.length;
    data.messages = data.messages.filter(m => m.id !== id);
    if (data.messages.length !== before) {
      save();
      io.emit('messageDeleted', id);
    }
  });

  // Закрепление (только админ)
  socket.on('pinMessage', (id) => {
    if (!socket.isAdmin) return;
    const msg = data.messages.find(m => m.id === id);
    if (!msg) return;
    if (msg.pinned) {
      msg.pinned = false;
    } else {
      data.messages.forEach(m => m.pinned = false);
      msg.pinned = true;
    }
    save();
    io.emit('messagePinned', { id: msg.id, pinned: msg.pinned });
  });

  // Мут по IP (только админ)
  socket.on('muteUser', ({ id, minutes }) => {
    if (!socket.isAdmin) return;
    const msg = data.messages.find(m => m.id === id);
    if (!msg || !msg.ip) return;
    if (msg.user === 'Artem') return;
    const mins = Math.max(1, Math.min(1440, parseInt(minutes) || 10));
    const until = Date.now() + mins * 60000;
    data.mutes[msg.ip] = { until };
    save();
    io.emit('userMuted', { ip: msg.ip, until });
  });
});

// Периодическая чистка старых сообщений (каждые 5 минут)
setInterval(cleanupOldMessages, 5 * 60 * 1000);

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Сервер «Магнитные бури» запущен: http://localhost:${PORT}`);
});