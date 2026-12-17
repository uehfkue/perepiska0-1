const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { promisify } = require('util');
const { Pool } = require('pg');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 8081;
const DATA_DIR = process.env.DATA_DIR ? path.resolve(process.env.DATA_DIR) : __dirname;
fs.mkdirSync(DATA_DIR, { recursive: true });
const UPLOADS_DIR = path.join(DATA_DIR, 'uploads');
const pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: process.env.DATABASE_SSL === 'false' ? false : (process.env.PGSSLMODE === 'disable' ? false : { rejectUnauthorized: false })
});
const scrypt = promisify(crypto.scrypt);
const MAX_ATTACHMENT_SIZE = 20 * 1024 * 1024;
const EDIT_WINDOW_MS = 15 * 60 * 1000;
const ASSISTANT_USERNAME = '__site_assistant__';
let assistantUserId = null;

const idTables = new Set(['users', 'posts', 'comments', 'messages', 'chat_groups', 'communities', 'notifications']);

function postgresSql(sql) {
    let index = 0;
    let ignoreInsert = /INSERT\s+OR\s+IGNORE\s+INTO/i.test(sql);
    let converted = sql
        .replace(/INSERT\s+OR\s+IGNORE\s+INTO/i, 'INSERT INTO')
        .replace(/\b([\w.]+)\s+COLLATE\s+NOCASE\b/gi, 'lower($1)')
        .replace(/\?/g, () => `$${++index}`);
    const tableMatch = converted.match(/^\s*(?:WITH\b[\s\S]*?\)\s*)?INSERT\s+INTO\s+([a-zA-Z_][\w]*)/i);
    if (tableMatch && idTables.has(tableMatch[1].toLowerCase()) && !/\bRETURNING\b/i.test(converted)) {
        converted = `${converted} RETURNING id`;
    }
    if (ignoreInsert && !/\bON\s+CONFLICT\b/i.test(converted)) {
        converted = converted.replace(/\s+RETURNING\s+id\s*$/i, '');
        converted = tableMatch && idTables.has(tableMatch[1].toLowerCase())
            ? `${converted} ON CONFLICT DO NOTHING RETURNING id`
            : `${converted} ON CONFLICT DO NOTHING`;
    }
    return converted;
}

async function run(sql, params = []) {
    const result = await pool.query(postgresSql(sql), params);
    return { lastID: result.rows[0]?.id, changes: result.rowCount };
}

async function get(sql, params = []) {
    const result = await pool.query(postgresSql(sql), params);
    return result.rows[0];
}

async function all(sql, params = []) {
    const result = await pool.query(postgresSql(sql), params);
    return result.rows;
}

async function createSession(token, userId, ownerToken = null) {
    await run(
        'INSERT INTO sessions (token, user_id, owner_token) VALUES (?, ?, ?)',
        [token, userId, ownerToken]
    );
}

async function removeSession(token) {
    const sessionsToRevoke = await all(
        'SELECT token FROM sessions WHERE token = ? OR owner_token = ?',
        [token, token]
    );
    await run('DELETE FROM sessions WHERE token = ?', [token]);
    const revokedTokens = new Set(sessionsToRevoke.map((session) => session.token));
    if (wss) {
        wss.clients.forEach((client) => {
            if (revokedTokens.has(client.sessionToken)) {
                client.close(1008, 'Сессия завершена');
            }
        });
    }
}

async function revokeUserSessions(userId) {
    const userSessions = await all('SELECT token FROM sessions WHERE user_id = ?', [userId]);
    for (const session of userSessions) {
        await removeSession(session.token);
    }
}

async function getSession(token) {
    if (!token) return null;
    return get(`
        SELECT sessions.user_id, sessions.owner_token,
               users.id, users.username, users.avatar, users.role, users.is_banned, users.is_assistant,
               owner.id AS owner_id, owner.role AS owner_role, owner.is_banned AS owner_is_banned
        FROM sessions
        JOIN users ON users.id = sessions.user_id
        LEFT JOIN sessions AS owner_session ON owner_session.token = sessions.owner_token
        LEFT JOIN users AS owner ON owner.id = owner_session.user_id
        WHERE sessions.token = ?
    `, [token]);
}

function isSessionValid(session) {
    return Boolean(session && !session.is_banned && (
        !session.is_assistant
        || (session.owner_token && session.owner_id && session.owner_role === 'admin' && !session.owner_is_banned)
    ));
}

function sendJson(res, status, data) {
    res.writeHead(status, {
        'Content-Type': 'application/json; charset=utf-8',
        'Access-Control-Allow-Origin': '*',
        'Access-Control-Allow-Headers': 'Content-Type, Authorization',
        'Access-Control-Allow-Methods': 'GET, POST, PATCH, DELETE, OPTIONS'
    });
    res.end(JSON.stringify(data));
}

function readJson(req) {
    return new Promise((resolve, reject) => {
        let body = '';
        req.on('data', (chunk) => {
            body += chunk;
            if (Buffer.byteLength(body) > 5 * 1024 * 1024) {
                reject(Object.assign(new Error('Файл слишком большой'), { status: 413 }));
                req.destroy();
            }
        });
        req.on('end', () => {
            try {
                resolve(JSON.parse(body || '{}'));
            } catch {
                reject(Object.assign(new Error('Некорректный формат данных'), { status: 400 }));
            }
        });
        req.on('error', reject);
    });
}

function readBuffer(req, maxBytes) {
    return new Promise((resolve, reject) => {
        const chunks = [];
        let size = 0;
        req.on('data', (chunk) => {
            size += chunk.length;
            if (size > maxBytes) {
                reject(Object.assign(new Error('Файл слишком большой (максимум 20 МБ)'), { status: 413 }));
                req.destroy();
                return;
            }
            chunks.push(chunk);
        });
        req.on('end', () => resolve(Buffer.concat(chunks)));
        req.on('error', reject);
    });
}

function attachmentType(fileName, contentType) {
    const extension = path.extname(fileName).toLowerCase();
    const types = {
        '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.png': 'image/png',
        '.gif': 'image/gif', '.webp': 'image/webp',
        '.mp4': 'video/mp4', '.webm': 'video/webm', '.mov': 'video/quicktime'
    };
    const inlineType = types[extension];
    return inlineType && contentType === inlineType ? inlineType : 'application/octet-stream';
}

function audioType(fileName, contentType) {
    const extension = path.extname(fileName).toLowerCase();
    const types = {
        '.mp3': 'audio/mpeg', '.wav': 'audio/wav', '.ogg': 'audio/ogg',
        '.oga': 'audio/ogg', '.m4a': 'audio/mp4', '.aac': 'audio/aac',
        '.flac': 'audio/flac', '.webm': 'audio/webm'
    };
    const type = types[extension];
    return type && (contentType === type || contentType === 'application/octet-stream' || contentType.startsWith('audio/'))
        ? type
        : null;
}

function emitToConversation(event, message) {
    const payload = JSON.stringify({ type: event, message });
    wss.clients.forEach((client) => {
        const belongs = message.group_id
            ? client.groupIds && client.groupIds.has(message.group_id)
            : client.userId === message.sender_id || client.userId === message.recipient_id;
        if (belongs && client.readyState === client.OPEN) client.send(payload);
    });
}

function emitToUser(userId, type, notification) {
    const payload = JSON.stringify({ type, notification });
    wss.clients.forEach((client) => {
        if (client.userId === userId && client.readyState === client.OPEN) client.send(payload);
    });
}

async function createNotification(recipientId, actorId, type, { postId = null, communityId = null, message = null } = {}) {
    if (!recipientId || recipientId === actorId) return null;
    const result = await run(
        `INSERT INTO notifications (recipient_id, actor_id, type, post_id, community_id, message)
         VALUES (?, ?, ?, ?, ?, ?)`,
        [recipientId, actorId, type, postId, communityId, message]
    );
    const notification = await get(`
        SELECT notifications.id, notifications.type, notifications.message, notifications.post_id,
               COALESCE(notifications.community_id, posts.community_id) AS community_id,
               notifications.created_at, notifications.read_at,
               actor.username AS actor_username, actor.avatar AS actor_avatar,
               posts.text AS post_text, communities.name AS community_name
        FROM notifications
        JOIN users AS actor ON actor.id = notifications.actor_id
        LEFT JOIN posts ON posts.id = notifications.post_id
        LEFT JOIN communities ON communities.id = COALESCE(notifications.community_id, posts.community_id)
        WHERE notifications.id = ?
    `, [result.lastID]);
    emitToUser(recipientId, 'notification-created', notification);
    return notification;
}

function messageConversationKey(message) {
    if (message.group_id) return `g:${message.group_id}`;
    const first = Math.min(message.sender_id, message.recipient_id);
    const second = Math.max(message.sender_id, message.recipient_id);
    return `d:${first}:${second}`;
}

function assistantConversationKey(userId) {
    const first = Math.min(userId, assistantUserId);
    const second = Math.max(userId, assistantUserId);
    return `d:${first}:${second}`;
}

function assistantReply(text) {
    const normalized = text.toLocaleLowerCase('ru');
    if (/привет|здравств|добрый день|доброе утро|добрый вечер/.test(normalized)) {
        return 'Привет! Я виртуальный помощник Переписьки. Напиши, что подсказать: регистрация, публикации или чаты.';
    }
    if (/парол|регистрац|зарегистр|аккаунт|войти|логин/.test(normalized)) {
        return 'Чтобы создать аккаунт, укажи никнейм и пароль на стартовом экране. Если аккаунт уже есть, нажми «Войти». Пароль можно сменить в настройках профиля.';
    }
    if (/публикац|пост|фото|видео|музык|опубликов/.test(normalized)) {
        return 'Открой вкладку «Профиль» и заполни форму «Поделись моментом». Можно добавить фото, видео или музыку, затем нажми «Опубликовать».';
    }
    if (/чат|сообщ|собеседник|пользовател|написать/.test(normalized)) {
        return 'Открой вкладку «Чаты», найди пользователя в списке или через поиск и отправь сообщение из диалога.';
    }
    if (/блок|заблок/.test(normalized)) {
        return 'Открой диалог с пользователем и нажми «Заблокировать» в верхней части чата.';
    }
    if (/спасибо|благодар/.test(normalized)) {
        return 'Пожалуйста! Если появится ещё вопрос, напиши мне.';
    }
    return 'Я пока могу подсказать про регистрацию и пароль, публикации, чаты и блокировку пользователей. Напиши вопрос подробнее или открой «Помощь» для частых вопросов.';
}

function publicMessageQuery() {
    return `SELECT messages.id, messages.sender_id, messages.recipient_id, messages.group_id,
                  messages.text, messages.created_at, messages.edited_at, messages.deleted_at,
                  messages.shared_post_id,
                  messages.attachment_name, messages.attachment_type, messages.attachment_size,
                  messages.attachment_path IS NOT NULL AS has_attachment, users.username
           FROM messages JOIN users ON users.id = messages.sender_id`;
}

function publicMessageById(messageId) {
    return get(`${publicMessageQuery()} WHERE messages.id = ?`, [messageId]);
}

async function userFromRequest(req) {
    const token = (req.headers.authorization || '').replace(/^Bearer\s+/i, '');
    const session = await getSession(token);
    if (!isSessionValid(session)) return null;
    return {
        id: session.id,
        username: session.username,
        avatar: session.avatar,
        role: session.role,
        is_banned: session.is_banned,
        is_assistant: session.is_assistant
    };
}

function validateImage(image) {
    if (image == null || image === '') return null;
    if (typeof image !== 'string' || image.length > 4 * 1024 * 1024 + 128) {
        throw Object.assign(new Error('Изображение слишком большое (максимум 3 МБ)'), { status: 400 });
    }
    if (!/^data:image\/(?:jpeg|png|webp|gif);base64,[A-Za-z0-9+/]+=*$/.test(image)) {
        throw Object.assign(new Error('Поддерживаются JPG, PNG, WebP и GIF'), { status: 400 });
    }
    return image;
}

async function handleAssistantInbox(req, res, url) {
    if (req.method === 'GET' && url.pathname === '/api/assistant/inbox') {
        const conversations = await all(`
            SELECT users.id, users.username, users.avatar,
                   (SELECT CASE WHEN messages.attachment_name LIKE 'circle-note-%' THEN 'Видео-кружок' ELSE messages.text END
                    FROM messages
                    WHERE (messages.sender_id = ? AND messages.recipient_id = users.id)
                       OR (messages.sender_id = users.id AND messages.recipient_id = ?)
                    ORDER BY messages.id DESC LIMIT 1) AS last_message,
                   (SELECT messages.created_at FROM messages
                    WHERE (messages.sender_id = ? AND messages.recipient_id = users.id)
                       OR (messages.sender_id = users.id AND messages.recipient_id = ?)
                    ORDER BY messages.id DESC LIMIT 1) AS last_message_at
            FROM users
            WHERE users.is_assistant = 0 AND users.is_banned = 0
              AND EXISTS(SELECT 1 FROM messages
                         WHERE (messages.sender_id = ? AND messages.recipient_id = users.id)
                            OR (messages.sender_id = users.id AND messages.recipient_id = ?))
            ORDER BY last_message_at DESC, users.username COLLATE NOCASE
        `, [assistantUserId, assistantUserId, assistantUserId, assistantUserId, assistantUserId, assistantUserId]);
        return sendJson(res, 200, { conversations });
    }

    const conversationMatch = url.pathname.match(/^\/api\/assistant\/inbox\/(\d+)\/messages$/);
    if (!conversationMatch) return sendJson(res, 404, { error: 'Страница не найдена' });
    const userId = Number(conversationMatch[1]);
    const contact = await get(
        'SELECT id FROM users WHERE id = ? AND is_assistant = 0 AND is_banned = 0',
        [userId]
    );
    if (!contact) return sendJson(res, 404, { error: 'Пользователь не найден' });

    if (req.method === 'GET') {
        const conversationKey = messageConversationKey({
            sender_id: assistantUserId,
            recipient_id: userId,
            group_id: null
        });
        const messages = await all(`
            SELECT messages.id, messages.sender_id, messages.recipient_id, messages.group_id,
                   messages.text, messages.created_at, messages.edited_at, messages.deleted_at,
                   messages.shared_post_id,
                   messages.attachment_name, messages.attachment_type, messages.attachment_size,
                   messages.attachment_path IS NOT NULL AS has_attachment, users.username,
                   EXISTS(SELECT 1 FROM message_hidden WHERE message_hidden.message_id = messages.id
                          AND message_hidden.user_id = ?) AS hidden_for_me,
                   EXISTS(SELECT 1 FROM message_pins WHERE message_pins.message_id = messages.id
                          AND message_pins.conversation_key = ?) AS pinned
            FROM messages JOIN users ON users.id = messages.sender_id
            WHERE ((messages.sender_id = ? AND messages.recipient_id = ?)
                OR (messages.sender_id = ? AND messages.recipient_id = ?))
              AND NOT EXISTS(SELECT 1 FROM message_hidden WHERE message_hidden.message_id = messages.id
                             AND message_hidden.user_id = ?)
            ORDER BY messages.id ASC
        `, [assistantUserId, conversationKey, assistantUserId, userId, userId, assistantUserId, assistantUserId]);
        return sendJson(res, 200, { messages });
    }

    if (req.method === 'POST') {
        const body = await readJson(req);
        const text = typeof body.text === 'string' ? body.text.trim() : '';
        if (!text || text.length > 1000) {
            return sendJson(res, 400, { error: 'Текст должен содержать от 1 до 1000 символов' });
        }
        const result = await run(
            'INSERT INTO messages (sender_id, recipient_id, text) VALUES (?, ?, ?)',
            [assistantUserId, userId, text]
        );
        const message = await publicMessageById(result.lastID);
        emitToConversation('chat-message', message);
        return sendJson(res, 201, { message });
    }

    return sendJson(res, 405, { error: 'Метод не поддерживается' });
}

async function handleApi(req, res, url) {
    if (req.method === 'OPTIONS') return sendJson(res, 204, {});

    if (req.method === 'POST' && url.pathname === '/api/register') {
        const body = await readJson(req);
        const username = typeof body.username === 'string' ? body.username.trim() : '';
        const password = typeof body.password === 'string' ? body.password : '';
        if (username.length < 2 || username.length > 24) {
            return sendJson(res, 400, { error: 'Никнейм должен содержать от 2 до 24 символов' });
        }
        if (username.toLocaleLowerCase('en').startsWith(ASSISTANT_USERNAME)) {
            return sendJson(res, 400, { error: 'Этот никнейм зарезервирован' });
        }
        if (password.length < 6 || password.length > 100) {
            return sendJson(res, 400, { error: 'Пароль должен содержать от 6 до 100 символов' });
        }
        const salt = crypto.randomBytes(16).toString('hex');
        const hash = (await scrypt(password, salt, 64)).toString('hex');
        let result;
        try {
            result = await run(
                'INSERT INTO users (username, password_hash, salt, avatar) VALUES (?, ?, ?, ?)',
                [username, hash, salt, validateImage(body.avatar)]
            );
        } catch (error) {
            if (error.code === 'SQLITE_CONSTRAINT') return sendJson(res, 409, { error: 'Этот никнейм уже занят' });
            throw error;
        }
        const token = crypto.randomBytes(32).toString('hex');
        await createSession(token, result.lastID);
        return sendJson(res, 201, {
            token,
            user: { id: result.lastID, username, avatar: body.avatar || null, role: 'user', is_banned: 0 }
        });
    }

    if (req.method === 'POST' && url.pathname === '/api/login') {
        const body = await readJson(req);
        const username = typeof body.username === 'string' ? body.username.trim() : '';
        const password = typeof body.password === 'string' ? body.password : '';
        const user = await get(
            'SELECT id, username, password_hash, salt, avatar, role, is_banned, is_assistant FROM users WHERE lower(username) = lower(?)',
            [username]
        );
        if (user && user.is_assistant) return sendJson(res, 401, { error: 'Неверный никнейм или пароль' });
        const hash = user ? (await scrypt(password, user.salt, 64)).toString('hex') : '';
        const valid = user && crypto.timingSafeEqual(Buffer.from(hash, 'hex'), Buffer.from(user.password_hash, 'hex'));
        if (!valid) return sendJson(res, 401, { error: 'Неверный никнейм или пароль' });
        if (user.is_banned) return sendJson(res, 403, { error: 'Аккаунт заблокирован администратором' });
        const token = crypto.randomBytes(32).toString('hex');
        await createSession(token, user.id);
        return sendJson(res, 200, {
            token,
            user: {
                id: user.id,
                username: user.username,
                avatar: user.avatar,
                role: user.role,
                is_banned: user.is_banned
            }
        });
    }

    const user = await userFromRequest(req);
    if (!user) return sendJson(res, 401, { error: 'Войдите в аккаунт, чтобы продолжить' });

    if (user.is_assistant) {
        if (req.method === 'GET' && url.pathname === '/api/me') {
            return sendJson(res, 200, { user: { ...user, username: 'Помощник', role: 'assistant' } });
        }
        if (req.method === 'POST' && url.pathname === '/api/logout') {
            await removeSession((req.headers.authorization || '').replace(/^Bearer\s+/i, ''));
            return sendJson(res, 200, { ok: true });
        }
        return handleAssistantInbox(req, res, url);
    }

    if (req.method === 'GET' && url.pathname === '/api/me') {
        return sendJson(res, 200, { user });
    }

    if (req.method === 'POST' && url.pathname === '/api/profile/avatar') {
        const body = await readJson(req);
        const avatar = validateImage(body.avatar);
        await run('UPDATE users SET avatar = ? WHERE id = ?', [avatar, user.id]);
        return sendJson(res, 200, { user: { ...user, avatar } });
    }

    if (req.method === 'POST' && url.pathname === '/api/profile/settings') {
        const body = await readJson(req);
        if (!body || typeof body !== 'object' || Array.isArray(body)) {
            return sendJson(res, 400, { error: 'Некорректные данные настроек' });
        }
        const username = typeof body.username === 'string' ? body.username.trim() : '';
        if (username.length < 2 || username.length > 24) {
            return sendJson(res, 400, { error: 'Имя должно содержать от 2 до 24 символов' });
        }

        const avatar = Object.prototype.hasOwnProperty.call(body, 'avatar')
            ? validateImage(body.avatar)
            : user.avatar;
        const newPassword = typeof body.newPassword === 'string' ? body.newPassword : '';
        if (body.newPassword != null && typeof body.newPassword !== 'string') {
            return sendJson(res, 400, { error: 'Некорректный новый пароль' });
        }

        const updates = ['username = ?', 'avatar = ?'];
        const params = [username, avatar];
        if (newPassword) {
            if (newPassword.length < 6 || newPassword.length > 100) {
                return sendJson(res, 400, { error: 'Пароль должен содержать от 6 до 100 символов' });
            }
            if (typeof body.currentPassword !== 'string' || !body.currentPassword) {
                return sendJson(res, 400, { error: 'Введите текущий пароль, чтобы задать новый' });
            }
            if (body.currentPassword.length > 100) {
                return sendJson(res, 400, { error: 'Текущий пароль не должен превышать 100 символов' });
            }
            const credentials = await get('SELECT password_hash, salt FROM users WHERE id = ?', [user.id]);
            const currentHash = (await scrypt(body.currentPassword, credentials.salt, 64)).toString('hex');
            const validPassword = crypto.timingSafeEqual(
                Buffer.from(currentHash, 'hex'),
                Buffer.from(credentials.password_hash, 'hex')
            );
            if (!validPassword) return sendJson(res, 401, { error: 'Неверный текущий пароль' });

            const salt = crypto.randomBytes(16).toString('hex');
            const passwordHash = (await scrypt(newPassword, salt, 64)).toString('hex');
            updates.push('password_hash = ?', 'salt = ?');
            params.push(passwordHash, salt);
        }

        params.push(user.id);
        try {
            await run(`UPDATE users SET ${updates.join(', ')} WHERE id = ?`, params);
        } catch (error) {
            if (error.code === 'SQLITE_CONSTRAINT') return sendJson(res, 409, { error: 'Это имя уже занято' });
            throw error;
        }
        return sendJson(res, 200, { user: { ...user, username, avatar } });
    }

    if (req.method === 'POST' && url.pathname === '/api/logout') {
        await removeSession((req.headers.authorization || '').replace(/^Bearer\s+/i, ''));
        return sendJson(res, 200, { ok: true });
    }

    if (url.pathname.startsWith('/api/admin')) {
        if (user.role !== 'admin') return sendJson(res, 403, { error: 'Недостаточно прав администратора' });

        if (req.method === 'POST' && url.pathname === '/api/admin/assistant/session') {
            const assistant = await get(
                'SELECT id, avatar FROM users WHERE is_assistant = 1 AND is_banned = 0 LIMIT 1'
            );
            if (!assistant) return sendJson(res, 500, { error: 'Аккаунт помощника не найден' });
            const token = crypto.randomBytes(32).toString('hex');
            const adminToken = (req.headers.authorization || '').replace(/^Bearer\s+/i, '');
            await createSession(token, assistant.id, adminToken);
            return sendJson(res, 200, {
                token,
                user: {
                    id: assistant.id,
                    username: 'Помощник',
                    avatar: assistant.avatar,
                    role: 'assistant',
                    is_banned: 0,
                    is_assistant: 1
                }
            });
        }

        if (req.method === 'GET' && url.pathname === '/api/admin/users') {
            const users = await all(`
                SELECT users.id, users.username, users.avatar, users.role, users.is_banned,
                       (SELECT COUNT(*) FROM posts WHERE posts.user_id = users.id) AS posts_count,
                       (SELECT COUNT(*) FROM messages WHERE messages.sender_id = users.id) AS messages_count
                FROM users
                WHERE users.is_assistant = 0
                ORDER BY users.role DESC, users.username COLLATE NOCASE
            `);
            return sendJson(res, 200, { users });
        }

        const adminUserMatch = url.pathname.match(/^\/api\/admin\/users\/(\d+)$/);
        if (adminUserMatch) {
            const targetId = Number(adminUserMatch[1]);
            const target = await get('SELECT id, username, role, is_banned, is_assistant FROM users WHERE id = ?', [targetId]);
            if (!target) return sendJson(res, 404, { error: 'Пользователь не найден' });
            if (target.is_assistant) return sendJson(res, 404, { error: 'Пользователь не найден' });

            if (req.method === 'PATCH') {
                const body = await readJson(req);
                const username = typeof body.username === 'string' ? body.username.trim() : target.username;
                if (username.length < 2 || username.length > 24) {
                    return sendJson(res, 400, { error: 'Имя должно содержать от 2 до 24 символов' });
                }
                const role = typeof body.role === 'string' ? body.role : target.role;
                if (!['user', 'admin'].includes(role)) {
                    return sendJson(res, 400, { error: 'Некорректная роль аккаунта' });
                }
                if (targetId === user.id && role !== 'admin') {
                    return sendJson(res, 400, { error: 'Нельзя снять роль администратора с собственного аккаунта' });
                }
                if (target.role === 'admin' && role !== 'admin') {
                    const adminCount = await get("SELECT COUNT(*) AS count FROM users WHERE role = 'admin' AND is_banned = 0");
                    if (adminCount.count <= 1) {
                        return sendJson(res, 400, { error: 'Нельзя оставить сайт без активного администратора' });
                    }
                }
                const updates = ['username = ?', 'role = ?'];
                const params = [username, role];
                if (typeof body.password === 'string' && body.password) {
                    if (body.password.length < 6 || body.password.length > 100) {
                        return sendJson(res, 400, { error: 'Пароль должен содержать от 6 до 100 символов' });
                    }
                    const salt = crypto.randomBytes(16).toString('hex');
                    const passwordHash = (await scrypt(body.password, salt, 64)).toString('hex');
                    updates.push('password_hash = ?', 'salt = ?');
                    params.push(passwordHash, salt);
                }
                params.push(targetId);
                try {
                    await run(`UPDATE users SET ${updates.join(', ')} WHERE id = ?`, params);
                } catch (error) {
                    if (error.code === 'SQLITE_CONSTRAINT') return sendJson(res, 409, { error: 'Это имя уже занято' });
                    throw error;
                }
                if ((typeof body.password === 'string' && body.password) || role !== target.role) {
                    await revokeUserSessions(targetId);
                }
                const updated = await get('SELECT id, username, avatar, role, is_banned FROM users WHERE id = ?', [targetId]);
                return sendJson(res, 200, { user: updated });
            }

            if (req.method === 'DELETE') {
                if (targetId === user.id) return sendJson(res, 400, { error: 'Нельзя удалить собственный аккаунт' });
                if (target.role === 'admin') {
                    const adminCount = await get("SELECT COUNT(*) AS count FROM users WHERE role = 'admin' AND is_banned = 0");
                    if (adminCount.count <= 1) {
                        return sendJson(res, 400, { error: 'Нельзя удалить последнего активного администратора' });
                    }
                }
                await run('DELETE FROM likes WHERE user_id = ?', [targetId]);
                await run('DELETE FROM comments WHERE user_id = ?', [targetId]);
                await run('DELETE FROM message_hidden WHERE user_id = ?', [targetId]);
                await run('DELETE FROM message_pins WHERE pinned_by = ?', [targetId]);
                await run('DELETE FROM messages WHERE sender_id = ? OR recipient_id = ?', [targetId, targetId]);
                await run('DELETE FROM posts WHERE user_id = ?', [targetId]);
                await run('DELETE FROM group_members WHERE user_id = ?', [targetId]);
                await run('DELETE FROM user_blocks WHERE blocker_id = ? OR blocked_id = ?', [targetId, targetId]);
                await run('DELETE FROM messages WHERE group_id IN (SELECT id FROM chat_groups WHERE created_by = ?)', [targetId]);
                await run('DELETE FROM chat_groups WHERE created_by = ?', [targetId]);
                await revokeUserSessions(targetId);
                await run('DELETE FROM users WHERE id = ?', [targetId]);
                return sendJson(res, 200, { ok: true });
            }
        }

        const adminBanMatch = url.pathname.match(/^\/api\/admin\/users\/(\d+)\/ban$/);
        if (adminBanMatch && (req.method === 'POST' || req.method === 'DELETE')) {
            const targetId = Number(adminBanMatch[1]);
            if (targetId === user.id) return sendJson(res, 400, { error: 'Нельзя заблокировать собственный аккаунт' });
            const target = await get('SELECT id, role, is_assistant FROM users WHERE id = ?', [targetId]);
            if (!target) return sendJson(res, 404, { error: 'Пользователь не найден' });
            if (target.is_assistant) return sendJson(res, 404, { error: 'Пользователь не найден' });
            if (req.method === 'POST' && target.role === 'admin') {
                const adminCount = await get("SELECT COUNT(*) AS count FROM users WHERE role = 'admin' AND is_banned = 0");
                if (adminCount.count <= 1) {
                    return sendJson(res, 400, { error: 'Нельзя заблокировать последнего активного администратора' });
                }
            }
            await run('UPDATE users SET is_banned = ? WHERE id = ?', [req.method === 'POST' ? 1 : 0, targetId]);
            if (req.method === 'POST') {
                await revokeUserSessions(targetId);
            }
            return sendJson(res, 200, { is_banned: req.method === 'POST' ? 1 : 0 });
        }
    }

    if (req.method === 'GET' && url.pathname === '/api/assistant') {
        return sendJson(res, 200, {
            assistant: { id: assistantUserId, username: 'Помощник', avatar: null }
        });
    }

    if (url.pathname === '/api/assistant/messages' && req.method === 'GET') {
        const conversationKey = assistantConversationKey(user.id);
        const messages = await all(`
            SELECT messages.id, messages.sender_id, messages.recipient_id, messages.group_id,
                   messages.text, messages.created_at, messages.edited_at, messages.deleted_at,
                   messages.shared_post_id,
                   messages.attachment_name, messages.attachment_type, messages.attachment_size,
                   messages.attachment_path IS NOT NULL AS has_attachment, users.username,
                   EXISTS(SELECT 1 FROM message_hidden WHERE message_hidden.message_id = messages.id
                          AND message_hidden.user_id = ?) AS hidden_for_me,
                   EXISTS(SELECT 1 FROM message_pins WHERE message_pins.message_id = messages.id
                          AND message_pins.conversation_key = ?) AS pinned
            FROM messages JOIN users ON users.id = messages.sender_id
            WHERE ((messages.sender_id = ? AND messages.recipient_id = ?)
                OR (messages.sender_id = ? AND messages.recipient_id = ?))
              AND NOT EXISTS(SELECT 1 FROM message_hidden WHERE message_hidden.message_id = messages.id
                             AND message_hidden.user_id = ?)
            ORDER BY messages.id ASC
        `, [user.id, conversationKey, user.id, assistantUserId, assistantUserId, user.id, user.id]);
        return sendJson(res, 200, { messages });
    }

    if (req.method === 'POST' && url.pathname === '/api/assistant/messages') {
        const body = await readJson(req);
        const text = typeof body.text === 'string' ? body.text.trim() : '';
        if (!text || text.length > 1000) {
            return sendJson(res, 400, { error: 'Текст должен содержать от 1 до 1000 символов' });
        }
        const userMessageResult = await run(
            'INSERT INTO messages (sender_id, recipient_id, text) VALUES (?, ?, ?)',
            [user.id, assistantUserId, text]
        );
        const userMessage = await publicMessageById(userMessageResult.lastID);
        const assistantMessageResult = await run(
            'INSERT INTO messages (sender_id, recipient_id, text) VALUES (?, ?, ?)',
            [assistantUserId, user.id, assistantReply(text)]
        );
        const reply = await publicMessageById(assistantMessageResult.lastID);
        emitToConversation('chat-message', userMessage);
        emitToConversation('chat-message', reply);
        return sendJson(res, 201, { messages: [userMessage, reply] });
    }

    if (req.method === 'GET' && url.pathname === '/api/users') {
        const users = await all(`
            SELECT users.id, users.username, users.avatar,
                   EXISTS(SELECT 1 FROM user_blocks WHERE blocker_id = ? AND blocked_id = users.id) AS blocked_by_me,
                   EXISTS(SELECT 1 FROM user_blocks WHERE blocker_id = users.id AND blocked_id = ?) AS blocked_you,
                   (SELECT CASE WHEN messages.attachment_name LIKE 'circle-note-%' THEN 'Видео-кружок' ELSE messages.text END
                    FROM messages
                    WHERE (messages.sender_id = ? AND messages.recipient_id = users.id)
                       OR (messages.sender_id = users.id AND messages.recipient_id = ?)
                    ORDER BY messages.id DESC LIMIT 1) AS last_message,
                   (SELECT messages.created_at FROM messages
                    WHERE (messages.sender_id = ? AND messages.recipient_id = users.id)
                       OR (messages.sender_id = users.id AND messages.recipient_id = ?)
                    ORDER BY messages.id DESC LIMIT 1) AS last_message_at
                   ,(SELECT COUNT(*) FROM messages AS unread_messages
                     WHERE unread_messages.sender_id = users.id
                       AND unread_messages.recipient_id = ?
                       AND unread_messages.group_id IS NULL
                       AND unread_messages.id > COALESCE((
                           SELECT conversation_reads.last_read_message_id
                           FROM conversation_reads
                           WHERE conversation_reads.user_id = ?
                             AND conversation_reads.conversation_key = CASE
                                 WHEN ${user.id} < users.id THEN 'd:${user.id}:' || users.id
                                 ELSE 'd:' || users.id || ':${user.id}'
                             END
                       ), 0)) AS unread_count
            FROM users
            WHERE users.id != ? AND users.is_assistant = 0
            ORDER BY CASE WHEN last_message_at IS NULL THEN 1 ELSE 0 END,
                     last_message_at DESC, users.username COLLATE NOCASE
        `, [user.id, user.id, user.id, user.id, user.id, user.id, user.id, user.id, user.id]);
        return sendJson(res, 200, { users });
    }

    const blockMatch = url.pathname.match(/^\/api\/users\/(\d+)\/block$/);
    if (blockMatch && (req.method === 'POST' || req.method === 'DELETE')) {
        const blockedId = Number(blockMatch[1]);
        if (blockedId === user.id || !await get('SELECT id FROM users WHERE id = ? AND is_assistant = 0', [blockedId])) {
            return sendJson(res, 404, { error: 'Пользователь не найден' });
        }
        if (req.method === 'POST') {
            await run('INSERT OR IGNORE INTO user_blocks (blocker_id, blocked_id) VALUES (?, ?)', [user.id, blockedId]);
        } else {
            await run('DELETE FROM user_blocks WHERE blocker_id = ? AND blocked_id = ?', [user.id, blockedId]);
        }
        return sendJson(res, 200, { blocked: req.method === 'POST' });
    }

    if (req.method === 'GET' && url.pathname === '/api/groups') {
        const groups = await all(`
            SELECT chat_groups.id, chat_groups.name,
                   (SELECT CASE WHEN messages.attachment_name LIKE 'circle-note-%' THEN 'Видео-кружок' ELSE messages.text END
                    FROM messages WHERE messages.group_id = chat_groups.id
                    ORDER BY messages.id DESC LIMIT 1) AS last_message,
                   (SELECT messages.created_at FROM messages WHERE messages.group_id = chat_groups.id
                    ORDER BY messages.id DESC LIMIT 1) AS last_message_at
                   ,(SELECT COUNT(*) FROM messages AS unread_messages
                     WHERE unread_messages.group_id = chat_groups.id
                       AND unread_messages.sender_id != ?
                       AND unread_messages.id > COALESCE((
                           SELECT conversation_reads.last_read_message_id
                           FROM conversation_reads
                           WHERE conversation_reads.user_id = ?
                             AND conversation_reads.conversation_key = 'g:' || chat_groups.id
                       ), 0)) AS unread_count
            FROM chat_groups JOIN group_members ON group_members.group_id = chat_groups.id
            WHERE group_members.user_id = ?
            ORDER BY COALESCE(last_message_at, chat_groups.created_at) DESC
        `, [user.id, user.id, user.id]);
        return sendJson(res, 200, { groups });
    }

    if (req.method === 'POST' && url.pathname === '/api/groups') {
        const body = await readJson(req);
        const name = typeof body.name === 'string' ? body.name.trim() : '';
        const memberIds = Array.isArray(body.memberIds)
            ? [...new Set(body.memberIds.map(Number).filter((id) => Number.isInteger(id) && id > 0 && id !== user.id))]
            : [];
        if (name.length < 2 || name.length > 50) {
            return sendJson(res, 400, { error: 'Название группы должно содержать от 2 до 50 символов' });
        }
        if (memberIds.length < 2 || memberIds.length > 50) {
            return sendJson(res, 400, { error: 'Выберите от 2 до 50 других участников' });
        }
        const usersFound = await get(`SELECT COUNT(*) AS count FROM users WHERE is_assistant = 0 AND id IN (${memberIds.map(() => '?').join(',')})`, memberIds);
        if (usersFound.count !== memberIds.length) return sendJson(res, 400, { error: 'Некоторые пользователи не найдены' });
        const result = await run('INSERT INTO chat_groups (name, created_by) VALUES (?, ?)', [name, user.id]);
        await run('INSERT INTO group_members (group_id, user_id, role) VALUES (?, ?, ?)', [result.lastID, user.id, 'admin']);
        for (const memberId of memberIds) {
            await run('INSERT INTO group_members (group_id, user_id, role) VALUES (?, ?, ?)', [result.lastID, memberId, 'member']);
        }
        wss.clients.forEach((client) => {
            if ([user.id, ...memberIds].includes(client.userId)) {
                client.groupIds.add(result.lastID);
                client.send(JSON.stringify({ type: 'groups-updated' }));
            }
        });
        return sendJson(res, 201, { group: { id: result.lastID, name } });
    }

    if (req.method === 'GET' && url.pathname === '/api/communities') {
        const communities = await all(`
            SELECT communities.id, communities.name, communities.description, communities.created_by, communities.created_at,
                   users.username AS creator_name,
                   (SELECT COUNT(*) FROM community_members
                    WHERE community_members.community_id = communities.id) AS members_count,
                   EXISTS(SELECT 1 FROM community_members
                          WHERE community_members.community_id = communities.id
                            AND community_members.user_id = ?) AS joined
            FROM communities JOIN users ON users.id = communities.created_by
            ORDER BY members_count DESC, communities.created_at DESC
        `, [user.id]);
        return sendJson(res, 200, { communities });
    }

    if (req.method === 'POST' && url.pathname === '/api/communities') {
        const body = await readJson(req);
        const name = typeof body.name === 'string' ? body.name.trim() : '';
        const description = typeof body.description === 'string' ? body.description.trim() : '';
        if (name.length < 2 || name.length > 50) {
            return sendJson(res, 400, { error: 'Название сообщества должно содержать от 2 до 50 символов' });
        }
        if (description.length > 280) {
            return sendJson(res, 400, { error: 'Описание не должно превышать 280 символов' });
        }
        const result = await run(
            'INSERT INTO communities (name, description, created_by) VALUES (?, ?, ?)',
            [name, description, user.id]
        );
        await run(
            'INSERT INTO community_members (community_id, user_id) VALUES (?, ?)',
            [result.lastID, user.id]
        );
        return sendJson(res, 201, {
            community: {
                id: result.lastID, name, description, creator_name: user.username,
                members_count: 1, joined: 1
            }
        });
    }

    const communityMembershipMatch = url.pathname.match(/^\/api\/communities\/(\d+)\/membership$/);
    if (communityMembershipMatch && (req.method === 'POST' || req.method === 'DELETE')) {
        const communityId = Number(communityMembershipMatch[1]);
        const community = await get('SELECT id, created_by FROM communities WHERE id = ?', [communityId]);
        if (!community) return sendJson(res, 404, { error: 'Сообщество не найдено' });
        if (req.method === 'POST') {
            const result = await run(
                'INSERT OR IGNORE INTO community_members (community_id, user_id) VALUES (?, ?)',
                [communityId, user.id]
            );
            if (result.changes) await createNotification(community.created_by, user.id, 'community_join', { communityId });
        } else {
            if (community.created_by === user.id) {
                return sendJson(res, 400, { error: 'Создатель не может покинуть своё сообщество' });
            }
            await run('DELETE FROM community_members WHERE community_id = ? AND user_id = ?', [communityId, user.id]);
        }
        return sendJson(res, 200, { joined: req.method === 'POST' });
    }

    const communityPostsMatch = url.pathname.match(/^\/api\/communities\/(\d+)\/posts$/);
    if (communityPostsMatch && (req.method === 'GET' || req.method === 'POST')) {
        const communityId = Number(communityPostsMatch[1]);
        if (!await get('SELECT id FROM communities WHERE id = ?', [communityId])) {
            return sendJson(res, 404, { error: 'Сообщество не найдено' });
        }
        if (req.method === 'POST') {
            if (!await get(
                'SELECT 1 FROM community_members WHERE community_id = ? AND user_id = ?',
                [communityId, user.id]
            )) return sendJson(res, 403, { error: 'Подпишитесь на сообщество, чтобы публиковать записи' });
            const body = await readJson(req);
            const text = typeof body.text === 'string' ? body.text.trim() : '';
            const image = validateImage(body.image);
            if (!text && !image) return sendJson(res, 400, { error: 'Добавьте текст или фотографию' });
            if (text.length > 1000) return sendJson(res, 400, { error: 'Текст не должен превышать 1000 символов' });
            const result = await run(
                'INSERT INTO posts (user_id, text, image, community_id) VALUES (?, ?, ?, ?)',
                [user.id, text, image, communityId]
            );
            return sendJson(res, 201, { id: result.lastID });
        }
        const posts = await all(`
            SELECT posts.id, posts.user_id, posts.text, posts.image, posts.created_at,
                   posts.media_name, posts.media_type, posts.media_size,
                   posts.media_path IS NOT NULL AS has_media,
                   posts.audio_name, posts.audio_type, posts.audio_size,
                   posts.audio_path IS NOT NULL AS has_audio,
                   users.username, users.avatar,
                   (SELECT COUNT(*) FROM likes WHERE likes.post_id = posts.id) AS likes,
                   EXISTS(SELECT 1 FROM likes WHERE likes.post_id = posts.id AND likes.user_id = ?) AS liked
            FROM posts JOIN users ON users.id = posts.user_id
            WHERE posts.community_id = ?
            ORDER BY posts.id DESC
        `, [user.id, communityId]);
        for (const post of posts) {
            post.comments = await all(`
                SELECT comments.id, comments.text, comments.created_at, users.username, users.avatar
                FROM comments JOIN users ON users.id = comments.user_id
                WHERE comments.post_id = ? ORDER BY comments.id ASC
            `, [post.id]);
        }
        return sendJson(res, 200, { posts });
    }

    if (req.method === 'GET' && url.pathname === '/api/notifications') {
        const [notifications, directMessages, groupMessages, unreadSocial, unreadDirect, unreadGroups] = await Promise.all([
            all(`
                SELECT notifications.id, notifications.type, notifications.message, notifications.post_id,
                       COALESCE(notifications.community_id, posts.community_id) AS community_id,
                       notifications.created_at, notifications.read_at,
                       actor.username AS actor_username, actor.avatar AS actor_avatar,
                       posts.text AS post_text, communities.name AS community_name
                FROM notifications
                JOIN users AS actor ON actor.id = notifications.actor_id
                LEFT JOIN posts ON posts.id = notifications.post_id
                LEFT JOIN communities ON communities.id = COALESCE(notifications.community_id, posts.community_id)
                WHERE notifications.recipient_id = ?
                ORDER BY notifications.id DESC
                LIMIT 50
            `, [user.id]),
            all(`
                SELECT messages.id AS message_id, messages.sender_id AS contact_id, messages.text,
                       messages.attachment_name, messages.created_at,
                       users.username AS actor_username, users.avatar AS actor_avatar,
                       CASE WHEN messages.id > COALESCE(conversation_reads.last_read_message_id, 0)
                            THEN NULL ELSE messages.created_at END AS read_at
                FROM messages
                JOIN users ON users.id = messages.sender_id
                LEFT JOIN conversation_reads ON conversation_reads.user_id = ?
                    AND conversation_reads.conversation_key = CASE
                        WHEN ${user.id} < messages.sender_id THEN 'd:${user.id}:' || messages.sender_id
                        ELSE 'd:' || messages.sender_id || ':${user.id}'
                    END
                WHERE messages.recipient_id = ? AND messages.sender_id != ?
                  AND messages.group_id IS NULL AND users.is_assistant = 0
                ORDER BY messages.id DESC
                LIMIT 50
            `, [user.id, user.id, user.id]),
            all(`
                SELECT messages.id AS message_id, messages.group_id, chat_groups.name AS group_name,
                       messages.text, messages.attachment_name, messages.created_at,
                       users.username AS actor_username, users.avatar AS actor_avatar,
                       CASE WHEN messages.id > COALESCE(conversation_reads.last_read_message_id, 0)
                            THEN NULL ELSE messages.created_at END AS read_at
                FROM messages
                JOIN users ON users.id = messages.sender_id
                JOIN chat_groups ON chat_groups.id = messages.group_id
                JOIN group_members ON group_members.group_id = chat_groups.id AND group_members.user_id = ?
                LEFT JOIN conversation_reads ON conversation_reads.user_id = ?
                    AND conversation_reads.conversation_key = 'g:' || messages.group_id
                WHERE messages.sender_id != ?
                ORDER BY messages.id DESC
                LIMIT 50
            `, [user.id, user.id, user.id]),
            get('SELECT COUNT(*) AS count FROM notifications WHERE recipient_id = ? AND read_at IS NULL', [user.id]),
            get(`
                SELECT COUNT(*) AS count
                FROM messages
                WHERE recipient_id = ? AND sender_id != ? AND group_id IS NULL
                  AND id > COALESCE((
                      SELECT last_read_message_id FROM conversation_reads
                      WHERE user_id = ?
                        AND conversation_key = CASE
                            WHEN ${user.id} < messages.sender_id THEN 'd:${user.id}:' || messages.sender_id
                            ELSE 'd:' || messages.sender_id || ':${user.id}'
                        END
                  ), 0)
            `, [user.id, user.id, user.id]),
            get(`
                SELECT COUNT(*) AS count
                FROM messages
                JOIN group_members ON group_members.group_id = messages.group_id AND group_members.user_id = ?
                WHERE messages.sender_id != ?
                  AND messages.id > COALESCE((
                      SELECT last_read_message_id FROM conversation_reads
                      WHERE user_id = ? AND conversation_key = 'g:' || messages.group_id
                  ), 0)
            `, [user.id, user.id, user.id])
        ]);
        const chatNotifications = [
            ...directMessages.map((message) => ({
                id: `chat-direct-${message.message_id}`,
                type: 'chat_message',
                message: message.text || (message.attachment_name?.startsWith('circle-note-')
                    ? 'Видео-кружок'
                    : message.attachment_name ? `Файл: ${message.attachment_name}` : 'Вложение'),
                created_at: message.created_at,
                read_at: message.read_at,
                actor_username: message.actor_username,
                actor_avatar: message.actor_avatar,
                contact_id: message.contact_id
            })),
            ...groupMessages.map((message) => ({
                id: `chat-group-${message.message_id}`,
                type: 'chat_message',
                message: message.text || (message.attachment_name?.startsWith('circle-note-')
                    ? 'Видео-кружок'
                    : message.attachment_name ? `Файл: ${message.attachment_name}` : 'Вложение'),
                created_at: message.created_at,
                read_at: message.read_at,
                actor_username: message.actor_username,
                actor_avatar: message.actor_avatar,
                group_id: message.group_id,
                group_name: message.group_name
            }))
        ];
         const recentNotifications = [...notifications, ...chatNotifications]
            .sort((left, right) => Date.parse(right.created_at) - Date.parse(left.created_at))
            .slice(0, 50);
        return sendJson(res, 200, {
            notifications: recentNotifications,
            unread_count: unreadSocial.count + unreadDirect.count + unreadGroups.count,
            unread_chat_count: unreadDirect.count + unreadGroups.count
        });
    }

    if (req.method === 'POST' && url.pathname === '/api/notifications/read') {
        await run(
            'UPDATE notifications SET read_at = CURRENT_TIMESTAMP WHERE recipient_id = ? AND read_at IS NULL',
            [user.id]
        );
        const conversations = await all(`
            SELECT 'd:' || MIN(sender_id, recipient_id) || ':' || MAX(sender_id, recipient_id) AS conversation_key,
                   MAX(id) AS last_message_id
            FROM messages
            WHERE group_id IS NULL AND (sender_id = ? OR recipient_id = ?)
            GROUP BY MIN(sender_id, recipient_id), MAX(sender_id, recipient_id)
            UNION ALL
            SELECT 'g:' || messages.group_id AS conversation_key, MAX(messages.id) AS last_message_id
            FROM messages
            JOIN group_members ON group_members.group_id = messages.group_id AND group_members.user_id = ?
            WHERE messages.group_id IS NOT NULL
            GROUP BY messages.group_id
        `, [user.id, user.id, user.id]);
        for (const conversation of conversations) {
            await run(`
                INSERT INTO conversation_reads (user_id, conversation_key, last_read_message_id)
                VALUES (?, ?, ?)
                ON CONFLICT(user_id, conversation_key) DO UPDATE SET
                    last_read_message_id = MAX(last_read_message_id, excluded.last_read_message_id)
            `, [user.id, conversation.conversation_key, conversation.last_message_id]);
        }
        return sendJson(res, 200, { read: true });
    }

    const notificationReadMatch = url.pathname.match(/^\/api\/notifications\/(\d+)\/read$/);
    if (req.method === 'PATCH' && notificationReadMatch) {
        const result = await run(
            'UPDATE notifications SET read_at = CURRENT_TIMESTAMP WHERE id = ? AND recipient_id = ?',
            [Number(notificationReadMatch[1]), user.id]
        );
        if (!result.changes) return sendJson(res, 404, { error: 'Уведомление не найдено' });
        return sendJson(res, 200, { read: true });
    }

    const directReadMatch = url.pathname.match(/^\/api\/chats\/(\d+)\/read$/);
    if (req.method === 'POST' && directReadMatch) {
        const contactId = Number(directReadMatch[1]);
        if (contactId === user.id || !await get('SELECT id FROM users WHERE id = ? AND is_assistant = 0', [contactId])) {
            return sendJson(res, 404, { error: 'Собеседник не найден' });
        }
        const first = Math.min(user.id, contactId);
        const second = Math.max(user.id, contactId);
        const conversationKey = `d:${first}:${second}`;
        const latest = await get(`
            SELECT COALESCE(MAX(id), 0) AS last_message_id
            FROM messages
            WHERE group_id IS NULL
              AND ((sender_id = ? AND recipient_id = ?) OR (sender_id = ? AND recipient_id = ?))
        `, [user.id, contactId, contactId, user.id]);
        await run(`
            INSERT INTO conversation_reads (user_id, conversation_key, last_read_message_id)
            VALUES (?, ?, ?)
            ON CONFLICT(user_id, conversation_key) DO UPDATE SET
                last_read_message_id = MAX(last_read_message_id, excluded.last_read_message_id)
        `, [user.id, conversationKey, latest.last_message_id]);
        return sendJson(res, 200, { read: true });
    }

    const groupReadMatch = url.pathname.match(/^\/api\/groups\/(\d+)\/read$/);
    if (req.method === 'POST' && groupReadMatch) {
        const groupId = Number(groupReadMatch[1]);
        if (!await get('SELECT 1 FROM group_members WHERE group_id = ? AND user_id = ?', [groupId, user.id])) {
            return sendJson(res, 404, { error: 'Группа не найдена' });
        }
        const latest = await get('SELECT COALESCE(MAX(id), 0) AS last_message_id FROM messages WHERE group_id = ?', [groupId]);
        await run(`
            INSERT INTO conversation_reads (user_id, conversation_key, last_read_message_id)
            VALUES (?, ?, ?)
            ON CONFLICT(user_id, conversation_key) DO UPDATE SET
                last_read_message_id = MAX(last_read_message_id, excluded.last_read_message_id)
        `, [user.id, `g:${groupId}`, latest.last_message_id]);
        return sendJson(res, 200, { read: true });
    }

    const groupSendMatch = url.pathname.match(/^\/api\/groups\/(\d+)\/messages$/);
    if (req.method === 'POST' && groupSendMatch) {
        const groupId = Number(groupSendMatch[1]);
        if (!await get('SELECT 1 FROM group_members WHERE group_id = ? AND user_id = ?', [groupId, user.id])) {
            return sendJson(res, 404, { error: 'Группа не найдена' });
        }
        const body = await readJson(req);
        const text = body && typeof body.text === 'string' ? body.text.trim() : '';
        if (!text || text.length > 1000) {
            return sendJson(res, 400, { error: 'Текст должен содержать от 1 до 1000 символов' });
        }
        const result = await run(
            'INSERT INTO messages (sender_id, recipient_id, group_id, text) VALUES (?, ?, ?, ?)',
            [user.id, user.id, groupId, text]
        );
        const message = await publicMessageById(result.lastID);
        emitToConversation('chat-message', message);
        return sendJson(res, 201, { message });
    }

    const groupMessagesMatch = url.pathname.match(/^\/api\/groups\/(\d+)\/messages$/);
    if (req.method === 'GET' && groupMessagesMatch) {
        const groupId = Number(groupMessagesMatch[1]);
        if (!await get('SELECT 1 FROM group_members WHERE group_id = ? AND user_id = ?', [groupId, user.id])) {
            return sendJson(res, 404, { error: 'Группа не найдена' });
        }
        const messages = await all(`
            SELECT messages.id, messages.sender_id, messages.recipient_id, messages.group_id,
                   messages.text, messages.created_at, messages.edited_at, messages.deleted_at,
                   messages.shared_post_id,
                   messages.attachment_name, messages.attachment_type, messages.attachment_size,
                   messages.attachment_path IS NOT NULL AS has_attachment, users.username,
                   EXISTS(SELECT 1 FROM message_hidden WHERE message_hidden.message_id = messages.id
                          AND message_hidden.user_id = ?) AS hidden_for_me,
                   EXISTS(SELECT 1 FROM message_pins WHERE message_pins.message_id = messages.id
                          AND message_pins.conversation_key = ?) AS pinned
            FROM messages JOIN users ON users.id = messages.sender_id
            WHERE messages.group_id = ?
              AND NOT EXISTS(SELECT 1 FROM message_hidden WHERE message_hidden.message_id = messages.id
                             AND message_hidden.user_id = ?)
            ORDER BY messages.id ASC
        `, [user.id, `g:${groupId}`, groupId, user.id]);
        return sendJson(res, 200, { messages });
    }

    const conversationSendMatch = url.pathname.match(/^\/api\/chats\/(\d+)\/messages$/);
    if (req.method === 'POST' && conversationSendMatch) {
        const contactId = Number(conversationSendMatch[1]);
        if (contactId === user.id || !await get('SELECT id FROM users WHERE id = ? AND is_assistant = 0', [contactId])) {
            return sendJson(res, 404, { error: 'Собеседник не найден' });
        }
        if (await get(`SELECT 1 FROM user_blocks WHERE
            (blocker_id = ? AND blocked_id = ?) OR (blocker_id = ? AND blocked_id = ?)`,
        [user.id, contactId, contactId, user.id])) {
            return sendJson(res, 403, { error: 'Нельзя отправить сообщение этому пользователю' });
        }
        const body = await readJson(req);
        const text = body && typeof body.text === 'string' ? body.text.trim() : '';
        if (!text || text.length > 1000) {
            return sendJson(res, 400, { error: 'Текст должен содержать от 1 до 1000 символов' });
        }
        const result = await run(
            'INSERT INTO messages (sender_id, recipient_id, text) VALUES (?, ?, ?)',
            [user.id, contactId, text]
        );
        const message = await publicMessageById(result.lastID);
        emitToConversation('chat-message', message);
        return sendJson(res, 201, { message });
    }

    const conversationMatch = url.pathname.match(/^\/api\/chats\/(\d+)\/messages$/);
    if (req.method === 'GET' && conversationMatch) {
        const contactId = Number(conversationMatch[1]);
        if (contactId === user.id || !await get('SELECT id FROM users WHERE id = ? AND is_assistant = 0', [contactId])) {
            return sendJson(res, 404, { error: 'Собеседник не найден' });
        }
        const first = Math.min(user.id, contactId);
        const second = Math.max(user.id, contactId);
        const messages = await all(`
            SELECT messages.id, messages.sender_id, messages.recipient_id, messages.group_id,
                   messages.text, messages.created_at, messages.edited_at, messages.deleted_at,
                   messages.shared_post_id,
                   messages.attachment_name, messages.attachment_type, messages.attachment_size,
                   messages.attachment_path IS NOT NULL AS has_attachment, users.username,
                   EXISTS(SELECT 1 FROM message_hidden WHERE message_hidden.message_id = messages.id
                          AND message_hidden.user_id = ?) AS hidden_for_me,
                   EXISTS(SELECT 1 FROM message_pins WHERE message_pins.message_id = messages.id
                          AND message_pins.conversation_key = ?) AS pinned
            FROM messages JOIN users ON users.id = messages.sender_id
            WHERE ((messages.sender_id = ? AND messages.recipient_id = ?)
                OR (messages.sender_id = ? AND messages.recipient_id = ?))
              AND NOT EXISTS(SELECT 1 FROM message_hidden WHERE message_hidden.message_id = messages.id
                             AND message_hidden.user_id = ?)
            ORDER BY messages.id ASC
        `, [user.id, `d:${first}:${second}`, user.id, contactId, contactId, user.id, user.id]);
        return sendJson(res, 200, { messages });
    }

    const messageActionMatch = url.pathname.match(/^\/api\/messages\/(\d+)(?:\/(pin|forward))?$/);
    if (messageActionMatch && ['PATCH', 'DELETE', 'POST'].includes(req.method)) {
        const messageId = Number(messageActionMatch[1]);
        const action = messageActionMatch[2] || '';
        const message = await get('SELECT * FROM messages WHERE id = ?', [messageId]);
        if (!message) return sendJson(res, 404, { error: 'Сообщение не найдено' });
        if (!message.group_id && await get(
            'SELECT 1 FROM users WHERE is_assistant = 1 AND id IN (?, ?)',
            [message.sender_id, message.recipient_id]
        )) return sendJson(res, 404, { error: 'Сообщение не найдено' });
        const isMember = message.group_id
            ? Boolean(await get('SELECT 1 FROM group_members WHERE group_id = ? AND user_id = ?', [message.group_id, user.id]))
            : message.sender_id === user.id || message.recipient_id === user.id;
        if (!isMember) return sendJson(res, 404, { error: 'Сообщение не найдено' });
        const conversationKey = messageConversationKey(message);

        if (req.method === 'PATCH' && !action) {
            const body = await readJson(req);
            const text = typeof body.text === 'string' ? body.text.trim() : '';
            if (message.sender_id !== user.id || message.deleted_at) {
                return sendJson(res, 403, { error: 'Можно редактировать только своё неудалённое сообщение' });
            }
            if (Date.now() - new Date(`${message.created_at.replace(' ', 'T')}Z`).getTime() > EDIT_WINDOW_MS) {
                return sendJson(res, 403, { error: 'Время для редактирования сообщения истекло' });
            }
            if (!text || text.length > 1000) return sendJson(res, 400, { error: 'Текст должен содержать от 1 до 1000 символов' });
            await run('UPDATE messages SET text = ?, edited_at = CURRENT_TIMESTAMP WHERE id = ?', [text, messageId]);
            const updated = await publicMessageById(messageId);
            emitToConversation('chat-updated', updated);
            return sendJson(res, 200, { message: updated });
        }

        if (req.method === 'DELETE' && !action) {
            const body = await readJson(req);
            if (body.scope === 'self') {
                await run('INSERT OR IGNORE INTO message_hidden (message_id, user_id) VALUES (?, ?)', [messageId, user.id]);
                return sendJson(res, 200, { deleted: true, scope: 'self' });
            }
            if (body.scope !== 'all') return sendJson(res, 400, { error: 'Укажите, удалить сообщение у себя или у всех' });
            if (message.sender_id !== user.id || message.deleted_at) {
                return sendJson(res, 403, { error: 'У всех можно удалить только своё неудалённое сообщение' });
            }
            const createdAt = new Date(`${message.created_at.replace(' ', 'T')}Z`).getTime();
            if (Date.now() - createdAt > 60 * 60 * 1000 * 24 * 2 + 12 * 60 * 60 * 1000) {
                return sendJson(res, 403, { error: 'Срок удаления сообщения у всех истёк' });
            }
            await run(`UPDATE messages SET text = '', deleted_at = CURRENT_TIMESTAMP,
                       shared_post_id = NULL, attachment_path = NULL, attachment_name = NULL,
                       attachment_type = NULL, attachment_size = NULL
                       WHERE id = ?`, [messageId]);
            const updated = await publicMessageById(messageId);
            emitToConversation('chat-updated', updated);
            return sendJson(res, 200, { deleted: true, scope: 'all' });
        }

        if (req.method === 'POST' && action === 'pin') {
            const body = await readJson(req);
            if (message.deleted_at) return sendJson(res, 400, { error: 'Нельзя закрепить удалённое сообщение' });
            if (body.pinned) {
                await run(`INSERT INTO message_pins (conversation_key, message_id, pinned_by)
                           VALUES (?, ?, ?)
                           ON CONFLICT(conversation_key) DO UPDATE SET message_id = excluded.message_id,
                           pinned_by = excluded.pinned_by`, [conversationKey, messageId, user.id]);
            } else {
                await run('DELETE FROM message_pins WHERE conversation_key = ? AND message_id = ?', [conversationKey, messageId]);
            }
            emitToConversation('chat-updated', { ...(await publicMessageById(messageId)), pinned: Boolean(body.pinned) });
            return sendJson(res, 200, { pinned: Boolean(body.pinned) });
        }

        if (req.method === 'POST' && action === 'forward') {
            const body = await readJson(req);
            if (message.deleted_at) return sendJson(res, 400, { error: 'Нельзя переслать удалённое сообщение' });
            let groupId = null;
            let recipientId = null;
            if (Number.isInteger(Number(body.groupId)) && Number(body.groupId) > 0) {
                groupId = Number(body.groupId);
                if (!await get('SELECT 1 FROM group_members WHERE group_id = ? AND user_id = ?', [groupId, user.id])) {
                    return sendJson(res, 404, { error: 'Группа не найдена' });
                }
            } else {
                recipientId = Number(body.recipientId);
                if (!Number.isInteger(recipientId) || recipientId <= 0 || recipientId === user.id
                    || !await get('SELECT 1 FROM users WHERE id = ? AND is_assistant = 0', [recipientId])) {
                    return sendJson(res, 400, { error: 'Выберите получателя пересылки' });
                }
                if (await get(`SELECT 1 FROM user_blocks WHERE
                    (blocker_id = ? AND blocked_id = ?) OR (blocker_id = ? AND blocked_id = ?)`,
                [user.id, recipientId, recipientId, user.id])) {
                    return sendJson(res, 403, { error: 'Нельзя отправить сообщение этому пользователю' });
                }
            }
            const result = await run(`INSERT INTO messages
                (sender_id, recipient_id, group_id, text, shared_post_id,
                 attachment_path, attachment_name, attachment_type, attachment_size)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
            [user.id, recipientId || user.id, groupId, message.text, message.shared_post_id,
                message.attachment_path,
                message.attachment_name, message.attachment_type, message.attachment_size]);
            const forwarded = await publicMessageById(result.lastID);
            emitToConversation('chat-message', forwarded);
            return sendJson(res, 201, { message: forwarded });
        }
    }

    const attachmentUploadMatch = url.pathname.match(/^\/api\/(?:chats|groups)\/(\d+)\/attachments$/);
    if (req.method === 'POST' && attachmentUploadMatch) {
        const isGroup = url.pathname.startsWith('/api/groups/');
        const conversationId = Number(attachmentUploadMatch[1]);
        let recipientId = null;
        let groupId = null;
        if (isGroup) {
            groupId = conversationId;
            if (!await get('SELECT 1 FROM group_members WHERE group_id = ? AND user_id = ?', [groupId, user.id])) {
                return sendJson(res, 404, { error: 'Группа не найдена' });
            }
        } else {
            recipientId = conversationId;
            if (recipientId === user.id || !await get('SELECT 1 FROM users WHERE id = ? AND is_assistant = 0', [recipientId])) {
                return sendJson(res, 404, { error: 'Собеседник не найден' });
            }
            if (await get(`SELECT 1 FROM user_blocks WHERE
                (blocker_id = ? AND blocked_id = ?) OR (blocker_id = ? AND blocked_id = ?)`,
            [user.id, recipientId, recipientId, user.id])) {
                return sendJson(res, 403, { error: 'Нельзя отправить сообщение этому пользователю' });
            }
        }
        let fileName;
        try {
            fileName = decodeURIComponent(req.headers['x-file-name'] || 'file');
        } catch {
            return sendJson(res, 400, { error: 'Некорректное имя файла' });
        }
        fileName = path.basename(fileName).replace(/[\u0000-\u001f\u007f]/g, '').slice(0, 200) || 'file';
        const file = await readBuffer(req, MAX_ATTACHMENT_SIZE);
        if (!file.length) return sendJson(res, 400, { error: 'Файл пуст' });
        const text = (url.searchParams.get('text') || '').trim();
        if (text.length > 1000) return sendJson(res, 400, { error: 'Подпись не должна превышать 1000 символов' });
        const storedName = `${crypto.randomBytes(24).toString('hex')}`;
        const storedPath = path.join(UPLOADS_DIR, storedName);
        await fs.promises.mkdir(UPLOADS_DIR, { recursive: true });
        await fs.promises.writeFile(storedPath, file, { flag: 'wx' });
        const contentType = attachmentType(fileName, req.headers['content-type'] || '');
        try {
            const result = await run(`INSERT INTO messages
                (sender_id, recipient_id, group_id, text, attachment_path, attachment_name, attachment_type, attachment_size)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
            [user.id, recipientId || user.id, groupId, text, storedPath, fileName, contentType, file.length]);
            const saved = await publicMessageById(result.lastID);
            emitToConversation('chat-message', saved);
            return sendJson(res, 201, { message: saved });
        } catch (error) {
            await fs.promises.unlink(storedPath);
            throw error;
        }
    }

    const attachmentMatch = url.pathname.match(/^\/api\/attachments\/(\d+)$/);
    if (req.method === 'GET' && attachmentMatch) {
        const attachmentMessage = await get('SELECT * FROM messages WHERE id = ?', [Number(attachmentMatch[1])]);
        if (!attachmentMessage || !attachmentMessage.attachment_path || attachmentMessage.deleted_at) {
            return sendJson(res, 404, { error: 'Файл не найден' });
        }
        if (!attachmentMessage.group_id && await get(
            'SELECT 1 FROM users WHERE is_assistant = 1 AND id IN (?, ?)',
            [attachmentMessage.sender_id, attachmentMessage.recipient_id]
        )) return sendJson(res, 404, { error: 'Файл не найден' });
        const canRead = attachmentMessage.group_id
            ? Boolean(await get('SELECT 1 FROM group_members WHERE group_id = ? AND user_id = ?', [attachmentMessage.group_id, user.id]))
            : attachmentMessage.sender_id === user.id || attachmentMessage.recipient_id === user.id;
        if (!canRead) return sendJson(res, 404, { error: 'Файл не найден' });
        const inline = attachmentMessage.attachment_type.startsWith('image/') || attachmentMessage.attachment_type.startsWith('video/');
        res.writeHead(200, {
            'Content-Type': attachmentMessage.attachment_type,
            'Content-Length': attachmentMessage.attachment_size,
            'Content-Disposition': `${inline ? 'inline' : 'attachment'}; filename*=UTF-8''${encodeURIComponent(attachmentMessage.attachment_name)}`,
            'X-Content-Type-Options': 'nosniff',
            'Cache-Control': 'private, no-store'
        });
        fs.createReadStream(attachmentMessage.attachment_path).pipe(res);
        return;
    }

    if (req.method === 'GET' && url.pathname === '/api/posts') {
        const posts = await all(`
            SELECT posts.id, posts.user_id, posts.text, posts.image, posts.created_at,
                   posts.media_name, posts.media_type, posts.media_size,
                   posts.media_path IS NOT NULL AS has_media,
                   posts.audio_name, posts.audio_type, posts.audio_size,
                   posts.audio_path IS NOT NULL AS has_audio,
                   users.username, users.avatar,
                   (SELECT COUNT(*) FROM likes WHERE likes.post_id = posts.id) AS likes,
                   EXISTS(SELECT 1 FROM likes WHERE likes.post_id = posts.id AND likes.user_id = ?) AS liked
            FROM posts JOIN users ON users.id = posts.user_id
            WHERE posts.community_id IS NULL
            ORDER BY posts.id DESC
        `, [user.id]);
        for (const post of posts) {
            post.comments = await all(`
                SELECT comments.id, comments.text, comments.created_at, users.username, users.avatar
                FROM comments JOIN users ON users.id = comments.user_id
                WHERE comments.post_id = ? ORDER BY comments.id ASC
            `, [post.id]);
        }
        return sendJson(res, 200, { posts });
    }

    const postMediaMatch = url.pathname.match(/^\/api\/posts\/(\d+)\/media$/);
    if (req.method === 'GET' && postMediaMatch) {
        const post = await get(
            'SELECT media_path, media_size, media_type FROM posts WHERE id = ?',
            [Number(postMediaMatch[1])]
        );
        if (!post || !post.media_path) return sendJson(res, 404, { error: 'Видео не найдено' });
        res.writeHead(200, {
            'Content-Type': post.media_type,
            'Content-Length': post.media_size,
            'Content-Disposition': 'inline',
            'X-Content-Type-Options': 'nosniff',
            'Cache-Control': 'private, no-store'
        });
        fs.createReadStream(post.media_path).pipe(res);
        return;
    }

    if (req.method === 'POST' && url.pathname === '/api/posts/media') {
        let fileName;
        try {
            fileName = decodeURIComponent(req.headers['x-file-name'] || 'video');
        } catch {
            return sendJson(res, 400, { error: 'Некорректное имя видеофайла' });
        }
        fileName = path.basename(fileName).replace(/[\u0000-\u001f\u007f]/g, '').slice(0, 200) || 'video';
        const contentType = attachmentType(fileName, req.headers['content-type'] || '');
        if (!contentType.startsWith('video/')) {
            return sendJson(res, 400, { error: 'Поддерживаются MP4, WebM и MOV' });
        }
        const text = (url.searchParams.get('text') || '').trim();
        if (text.length > 1000) return sendJson(res, 400, { error: 'Текст не должен превышать 1000 символов' });
        const file = await readBuffer(req, MAX_ATTACHMENT_SIZE);
        if (!file.length) return sendJson(res, 400, { error: 'Видеофайл пуст' });
        const storedPath = path.join(UPLOADS_DIR, crypto.randomBytes(24).toString('hex'));
        await fs.promises.mkdir(UPLOADS_DIR, { recursive: true });
        await fs.promises.writeFile(storedPath, file, { flag: 'wx' });
        try {
            const result = await run(`INSERT INTO posts
                (user_id, text, media_path, media_name, media_type, media_size)
                VALUES (?, ?, ?, ?, ?, ?)`,
            [user.id, text, storedPath, fileName, contentType, file.length]);
            return sendJson(res, 201, { id: result.lastID });
        } catch (error) {
            await fs.promises.unlink(storedPath);
            throw error;
        }
    }

    const postAudioMatch = url.pathname.match(/^\/api\/posts\/(\d+)\/audio$/);
    if (req.method === 'GET' && postAudioMatch) {
        const post = await get('SELECT audio_path, audio_size, audio_type FROM posts WHERE id = ?', [Number(postAudioMatch[1])]);
        if (!post || !post.audio_path) return sendJson(res, 404, { error: 'Аудио не найдено' });
        res.writeHead(200, {
            'Content-Type': post.audio_type,
            'Content-Length': post.audio_size,
            'Content-Disposition': 'inline',
            'X-Content-Type-Options': 'nosniff',
            'Cache-Control': 'private, no-store'
        });
        fs.createReadStream(post.audio_path).pipe(res);
        return;
    }

    if (req.method === 'POST' && url.pathname === '/api/posts/audio') {
        let fileName;
        try {
            fileName = decodeURIComponent(req.headers['x-file-name'] || 'audio');
        } catch {
            return sendJson(res, 400, { error: 'Некорректное имя аудиофайла' });
        }
        fileName = path.basename(fileName).replace(/[\u0000-\u001f\u007f]/g, '').slice(0, 200) || 'audio';
        const contentType = audioType(fileName, req.headers['content-type'] || '');
        if (!contentType) {
            return sendJson(res, 400, { error: 'Поддерживаются MP3, WAV, OGG, M4A, AAC, FLAC и WebM' });
        }
        const text = (url.searchParams.get('text') || '').trim();
        if (text.length > 1000) return sendJson(res, 400, { error: 'Текст не должен превышать 1000 символов' });
        const file = await readBuffer(req, MAX_ATTACHMENT_SIZE);
        if (!file.length) return sendJson(res, 400, { error: 'Аудиофайл пуст' });
        const storedPath = path.join(UPLOADS_DIR, crypto.randomBytes(24).toString('hex'));
        await fs.promises.mkdir(UPLOADS_DIR, { recursive: true });
        await fs.promises.writeFile(storedPath, file, { flag: 'wx' });
        try {
            const result = await run(`INSERT INTO posts
                (user_id, text, audio_path, audio_name, audio_type, audio_size)
                VALUES (?, ?, ?, ?, ?, ?)`,
            [user.id, text, storedPath, fileName, contentType, file.length]);
            return sendJson(res, 201, { id: result.lastID });
        } catch (error) {
            await fs.promises.unlink(storedPath);
            throw error;
        }
    }

    if (req.method === 'POST' && url.pathname === '/api/posts') {
        const body = await readJson(req);
        const text = typeof body.text === 'string' ? body.text.trim() : '';
        const image = validateImage(body.image);
        if (!text && !image) return sendJson(res, 400, { error: 'Добавьте текст или фотографию' });
        if (text.length > 1000) return sendJson(res, 400, { error: 'Текст не должен превышать 1000 символов' });
        const result = await run('INSERT INTO posts (user_id, text, image) VALUES (?, ?, ?)', [user.id, text, image]);
        return sendJson(res, 201, { id: result.lastID });
    }

    const postDeleteMatch = url.pathname.match(/^\/api\/posts\/(\d+)$/);
    if (req.method === 'DELETE' && postDeleteMatch) {
        if (user.role !== 'admin') {
            return sendJson(res, 403, { error: 'Удалять публикации может только администратор' });
        }
        const postId = Number(postDeleteMatch[1]);
        const post = await get(
            'SELECT id, media_path, audio_path FROM posts WHERE id = ?',
            [postId]
        );
        if (!post) return sendJson(res, 404, { error: 'Публикация не найдена' });

        await run('DELETE FROM likes WHERE post_id = ?', [postId]);
        await run('DELETE FROM comments WHERE post_id = ?', [postId]);
        await run('UPDATE messages SET shared_post_id = NULL WHERE shared_post_id = ?', [postId]);
        await run('DELETE FROM posts WHERE id = ?', [postId]);

        for (const filePath of [post.media_path, post.audio_path]) {
            if (filePath) {
                try {
                    await fs.promises.unlink(filePath);
                } catch (error) {
                    if (error.code !== 'ENOENT') console.error('Не удалось удалить файл публикации:', error);
                }
            }
        }
        return sendJson(res, 200, { ok: true });
    }

    const postShareMatch = url.pathname.match(/^\/api\/posts\/(\d+)\/share$/);
    if (req.method === 'POST' && postShareMatch) {
        const body = await readJson(req);
        const postId = Number(postShareMatch[1]);
        const recipientId = Number(body && body.recipientId);
        if (!Number.isInteger(recipientId) || recipientId <= 0 || recipientId === user.id) {
            return sendJson(res, 400, { error: 'Выберите собеседника для отправки рилса' });
        }
        const post = await get(
            'SELECT id FROM posts WHERE id = ? AND (image IS NOT NULL OR media_path IS NOT NULL)',
            [postId]
        );
        if (!post) return sendJson(res, 404, { error: 'Рилс не найден' });
        if (!await get('SELECT id FROM users WHERE id = ? AND is_assistant = 0', [recipientId])) {
            return sendJson(res, 404, { error: 'Собеседник не найден' });
        }
        if (await get(`SELECT 1 FROM user_blocks WHERE
            (blocker_id = ? AND blocked_id = ?) OR (blocker_id = ? AND blocked_id = ?)`,
        [user.id, recipientId, recipientId, user.id])) {
            return sendJson(res, 403, { error: 'Нельзя отправить сообщение этому пользователю' });
        }
        const result = await run(`INSERT INTO messages
            (sender_id, recipient_id, group_id, text, shared_post_id)
            VALUES (?, ?, NULL, ?, ?)`,
        [user.id, recipientId, 'Поделился рилсом', postId]);
        const sharedMessage = await publicMessageById(result.lastID);
        emitToConversation('chat-message', sharedMessage);
        return sendJson(res, 201, { message: sharedMessage });
    }

    const likeMatch = url.pathname.match(/^\/api\/posts\/(\d+)\/like$/);
    if (req.method === 'POST' && likeMatch) {
        const postId = Number(likeMatch[1]);
        const post = await get('SELECT id, user_id, community_id FROM posts WHERE id = ?', [postId]);
        if (!post) {
            return sendJson(res, 404, { error: 'Публикация не найдена' });
        }
        const existing = await get('SELECT 1 FROM likes WHERE post_id = ? AND user_id = ?', [postId, user.id]);
        if (existing) await run('DELETE FROM likes WHERE post_id = ? AND user_id = ?', [postId, user.id]);
        else {
            await run('INSERT INTO likes (post_id, user_id) VALUES (?, ?)', [postId, user.id]);
            await createNotification(post.user_id, user.id, 'like', {
                postId,
                communityId: post.community_id
            });
        }
        const count = await get('SELECT COUNT(*) AS count FROM likes WHERE post_id = ?', [postId]);
        return sendJson(res, 200, { liked: !existing, likes: count.count });
    }

    const commentMatch = url.pathname.match(/^\/api\/posts\/(\d+)\/comments$/);
    if (req.method === 'POST' && commentMatch) {
        const postId = Number(commentMatch[1]);
        const body = await readJson(req);
        const text = typeof body.text === 'string' ? body.text.trim() : '';
        if (!text || text.length > 500) {
            return sendJson(res, 400, { error: 'Комментарий должен содержать от 1 до 500 символов' });
        }
        const post = await get('SELECT id, user_id, community_id FROM posts WHERE id = ?', [postId]);
        if (!post) {
            return sendJson(res, 404, { error: 'Публикация не найдена' });
        }
        await run('INSERT INTO comments (post_id, user_id, text) VALUES (?, ?, ?)', [postId, user.id, text]);
        await createNotification(post.user_id, user.id, 'comment', {
            postId,
            communityId: post.community_id,
            message: text
        });
        return sendJson(res, 201, { ok: true });
    }

    return sendJson(res, 404, { error: 'Страница не найдена' });
}

async function initializeLegacyDatabase() {
    await run('PRAGMA foreign_keys = ON');
    await run('PRAGMA journal_mode = WAL');
    await run('PRAGMA synchronous = NORMAL');
    await run('PRAGMA busy_timeout = 10000');
    await run(`CREATE TABLE IF NOT EXISTS users (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        username TEXT NOT NULL COLLATE NOCASE UNIQUE,
        password_hash TEXT NOT NULL,
        salt TEXT NOT NULL,
        avatar TEXT
    )`);
    const userColumns = await all('PRAGMA table_info(users)');
    const existingUserColumns = new Set(userColumns.map((column) => column.name));
    if (!existingUserColumns.has('role')) await run("ALTER TABLE users ADD COLUMN role TEXT NOT NULL DEFAULT 'user'");
    if (!existingUserColumns.has('is_banned')) await run('ALTER TABLE users ADD COLUMN is_banned INTEGER NOT NULL DEFAULT 0');
    if (!existingUserColumns.has('is_assistant')) await run('ALTER TABLE users ADD COLUMN is_assistant INTEGER NOT NULL DEFAULT 0');
    await run(`CREATE TABLE IF NOT EXISTS sessions (
        token TEXT PRIMARY KEY,
        user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        owner_token TEXT REFERENCES sessions(token) ON DELETE CASCADE,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )`);
    await run('CREATE INDEX IF NOT EXISTS sessions_user_id ON sessions(user_id)');
    await run('CREATE INDEX IF NOT EXISTS sessions_owner_token ON sessions(owner_token)');
    let assistant = await get('SELECT id FROM users WHERE is_assistant = 1 LIMIT 1');
    if (!assistant) {
        let assistantUsername = ASSISTANT_USERNAME;
        if (await get('SELECT id FROM users WHERE lower(username) = lower(?)', [assistantUsername])) {
            assistantUsername = `${ASSISTANT_USERNAME}-${crypto.randomBytes(4).toString('hex')}`;
        }
        const assistantSalt = crypto.randomBytes(16).toString('hex');
        const assistantPassword = crypto.randomBytes(32).toString('hex');
        const assistantHash = (await scrypt(assistantPassword, assistantSalt, 64)).toString('hex');
        const result = await run(
            'INSERT INTO users (username, password_hash, salt, avatar, role, is_banned, is_assistant) VALUES (?, ?, ?, NULL, ?, 0, 1)',
            [assistantUsername, assistantHash, assistantSalt, 'user']
        );
        assistantUserId = result.lastID;
    } else {
        assistantUserId = assistant.id;
    }
    const adminUsername = (process.env.ADMIN_USERNAME || 'admin').trim().slice(0, 24);
    const adminPassword = process.env.ADMIN_PASSWORD || 'admin123';
    const existingAdmin = await get(
        'SELECT id FROM users WHERE lower(username) = lower(?)',
        [adminUsername]
    );
    if (!existingAdmin) {
        const adminSalt = crypto.randomBytes(16).toString('hex');
        const adminHash = (await scrypt(adminPassword, adminSalt, 64)).toString('hex');
        await run(
            'INSERT INTO users (username, password_hash, salt, avatar, role, is_banned) VALUES (?, ?, ?, NULL, ?, 0)',
            [adminUsername, adminHash, adminSalt, 'admin']
        );
    } else {
        await run("UPDATE users SET role = 'admin' WHERE id = ?", [existingAdmin.id]);
    }
    await run(`CREATE TABLE IF NOT EXISTS posts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id INTEGER NOT NULL REFERENCES users(id),
        community_id INTEGER REFERENCES communities(id) ON DELETE CASCADE,
        text TEXT NOT NULL DEFAULT '',
        image TEXT,
        audio_path TEXT,
        audio_name TEXT,
        audio_type TEXT,
        audio_size INTEGER,
        media_path TEXT,
        media_name TEXT,
        media_type TEXT,
        media_size INTEGER,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )`);
    const postColumns = await all('PRAGMA table_info(posts)');
    const existingPostColumns = new Set(postColumns.map((column) => column.name));
    const postAdditions = {
        community_id: 'INTEGER REFERENCES communities(id) ON DELETE CASCADE',
        audio_path: 'TEXT',
        audio_name: 'TEXT',
        audio_type: 'TEXT',
        audio_size: 'INTEGER',
        media_path: 'TEXT',
        media_name: 'TEXT',
        media_type: 'TEXT',
        media_size: 'INTEGER'
    };
    for (const [column, definition] of Object.entries(postAdditions)) {
        if (!existingPostColumns.has(column)) await run(`ALTER TABLE posts ADD COLUMN ${column} ${definition}`);
    }
    await run(`CREATE TABLE IF NOT EXISTS likes (
        post_id INTEGER NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
        user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        PRIMARY KEY (post_id, user_id)
    )`);
    await run(`CREATE TABLE IF NOT EXISTS comments (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        post_id INTEGER NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
        user_id INTEGER NOT NULL REFERENCES users(id),
        text TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )`);
    await run(`CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        sender_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        recipient_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        text TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        group_id INTEGER REFERENCES chat_groups(id),
        edited_at TEXT,
        deleted_at TEXT,
        attachment_path TEXT,
        attachment_name TEXT,
        attachment_type TEXT,
        attachment_size INTEGER,
        shared_post_id INTEGER REFERENCES posts(id) ON DELETE SET NULL
    )`);
    await run(`CREATE TABLE IF NOT EXISTS chat_groups (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        created_by INTEGER NOT NULL REFERENCES users(id),
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )`);
    await run(`CREATE TABLE IF NOT EXISTS group_members (
        group_id INTEGER NOT NULL REFERENCES chat_groups(id) ON DELETE CASCADE,
        user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        role TEXT NOT NULL DEFAULT 'member',
        PRIMARY KEY (group_id, user_id)
    )`);
    await run(`CREATE TABLE IF NOT EXISTS conversation_reads (
        user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        conversation_key TEXT NOT NULL,
        last_read_message_id INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (user_id, conversation_key)
    )`);
    await run(`CREATE TABLE IF NOT EXISTS communities (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        description TEXT NOT NULL DEFAULT '',
        created_by INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )`);
    await run(`CREATE TABLE IF NOT EXISTS community_members (
        community_id INTEGER NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
        user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        joined_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (community_id, user_id)
    )`);
    await run(`CREATE TABLE IF NOT EXISTS notifications (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        recipient_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        actor_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        type TEXT NOT NULL CHECK(type IN ('like', 'comment', 'community_join')),
        post_id INTEGER REFERENCES posts(id) ON DELETE CASCADE,
        community_id INTEGER REFERENCES communities(id) ON DELETE CASCADE,
        message TEXT,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        read_at TEXT
    )`);
    await run('CREATE INDEX IF NOT EXISTS notifications_recipient_unread ON notifications(recipient_id, read_at, id DESC)');
    await run(`CREATE TABLE IF NOT EXISTS user_blocks (
        blocker_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        blocked_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (blocker_id, blocked_id)
    )`);
    await run(`CREATE TABLE IF NOT EXISTS message_hidden (
        message_id INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
        user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        PRIMARY KEY (message_id, user_id)
    )`);
    await run(`CREATE TABLE IF NOT EXISTS message_pins (
        conversation_key TEXT PRIMARY KEY,
        message_id INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
        pinned_by INTEGER NOT NULL REFERENCES users(id),
        pinned_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )`);
    const messageColumns = await all('PRAGMA table_info(messages)');
    const existingColumns = new Set(messageColumns.map((column) => column.name));
    const additions = {
        group_id: 'INTEGER REFERENCES chat_groups(id)',
        edited_at: 'TEXT',
        deleted_at: 'TEXT',
        attachment_path: 'TEXT',
        attachment_name: 'TEXT',
        attachment_type: 'TEXT',
        attachment_size: 'INTEGER',
        shared_post_id: 'INTEGER REFERENCES posts(id) ON DELETE SET NULL'
    };
    for (const [column, definition] of Object.entries(additions)) {
        if (!existingColumns.has(column)) await run(`ALTER TABLE messages ADD COLUMN ${column} ${definition}`);
    }
}

async function initializeDatabase() {
    await run(`CREATE TABLE IF NOT EXISTS users (
        id BIGSERIAL PRIMARY KEY,
        username TEXT NOT NULL,
        password_hash TEXT NOT NULL,
        salt TEXT NOT NULL,
        avatar TEXT,
        role TEXT NOT NULL DEFAULT 'user',
        is_banned INTEGER NOT NULL DEFAULT 0,
        is_assistant INTEGER NOT NULL DEFAULT 0
    )`);
    await run('CREATE UNIQUE INDEX IF NOT EXISTS users_username_lower ON users (lower(username))');
    await run(`CREATE TABLE IF NOT EXISTS sessions (
        token TEXT PRIMARY KEY,
        user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        owner_token TEXT REFERENCES sessions(token) ON DELETE CASCADE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )`);
    await run('CREATE INDEX IF NOT EXISTS sessions_user_id ON sessions(user_id)');
    await run('CREATE INDEX IF NOT EXISTS sessions_owner_token ON sessions(owner_token)');
    await run(`CREATE TABLE IF NOT EXISTS chat_groups (
        id BIGSERIAL PRIMARY KEY,
        name TEXT NOT NULL,
        created_by BIGINT NOT NULL REFERENCES users(id),
        created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )`);
    await run(`CREATE TABLE IF NOT EXISTS communities (
        id BIGSERIAL PRIMARY KEY,
        name TEXT NOT NULL,
        description TEXT NOT NULL DEFAULT '',
        created_by BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )`);
    await run(`CREATE TABLE IF NOT EXISTS posts (
        id BIGSERIAL PRIMARY KEY,
        user_id BIGINT NOT NULL REFERENCES users(id),
        community_id BIGINT REFERENCES communities(id) ON DELETE CASCADE,
        text TEXT NOT NULL DEFAULT '',
        image TEXT,
        audio_path TEXT,
        audio_name TEXT,
        audio_type TEXT,
        audio_size BIGINT,
        media_path TEXT,
        media_name TEXT,
        media_type TEXT,
        media_size BIGINT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )`);
    await run(`CREATE TABLE IF NOT EXISTS messages (
        id BIGSERIAL PRIMARY KEY,
        sender_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        recipient_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        text TEXT NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        group_id BIGINT REFERENCES chat_groups(id),
        edited_at TIMESTAMPTZ,
        deleted_at TIMESTAMPTZ,
        attachment_path TEXT,
        attachment_name TEXT,
        attachment_type TEXT,
        attachment_size BIGINT,
        shared_post_id BIGINT REFERENCES posts(id) ON DELETE SET NULL
    )`);
    await run(`CREATE TABLE IF NOT EXISTS likes (
        post_id BIGINT NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
        user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        PRIMARY KEY (post_id, user_id)
    )`);
    await run(`CREATE TABLE IF NOT EXISTS comments (
        id BIGSERIAL PRIMARY KEY,
        post_id BIGINT NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
        user_id BIGINT NOT NULL REFERENCES users(id),
        text TEXT NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )`);
    await run(`CREATE TABLE IF NOT EXISTS group_members (
        group_id BIGINT NOT NULL REFERENCES chat_groups(id) ON DELETE CASCADE,
        user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        role TEXT NOT NULL DEFAULT 'member',
        PRIMARY KEY (group_id, user_id)
    )`);
    await run(`CREATE TABLE IF NOT EXISTS conversation_reads (
        user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        conversation_key TEXT NOT NULL,
        last_read_message_id BIGINT NOT NULL DEFAULT 0,
        PRIMARY KEY (user_id, conversation_key)
    )`);
    await run(`CREATE TABLE IF NOT EXISTS community_members (
        community_id BIGINT NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
        user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        joined_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        PRIMARY KEY (community_id, user_id)
    )`);
    await run(`CREATE TABLE IF NOT EXISTS notifications (
        id BIGSERIAL PRIMARY KEY,
        recipient_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        actor_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        type TEXT NOT NULL CHECK(type IN ('like', 'comment', 'community_join')),
        post_id BIGINT REFERENCES posts(id) ON DELETE CASCADE,
        community_id BIGINT REFERENCES communities(id) ON DELETE CASCADE,
        message TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        read_at TIMESTAMPTZ
    )`);
    await run('CREATE INDEX IF NOT EXISTS notifications_recipient_unread ON notifications(recipient_id, read_at, id DESC)');
    await run(`CREATE TABLE IF NOT EXISTS user_blocks (
        blocker_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        blocked_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        PRIMARY KEY (blocker_id, blocked_id)
    )`);
    await run(`CREATE TABLE IF NOT EXISTS message_hidden (
        message_id BIGINT NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
        user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        PRIMARY KEY (message_id, user_id)
    )`);
    await run(`CREATE TABLE IF NOT EXISTS message_pins (
        conversation_key TEXT PRIMARY KEY,
        message_id BIGINT NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
        pinned_by BIGINT NOT NULL REFERENCES users(id),
        pinned_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )`);

    let assistant = await get('SELECT id FROM users WHERE is_assistant = 1 LIMIT 1');
    if (!assistant) {
        const assistantUsername = `${ASSISTANT_USERNAME}-${crypto.randomBytes(4).toString('hex')}`;
        const assistantSalt = crypto.randomBytes(16).toString('hex');
        const assistantPassword = crypto.randomBytes(32).toString('hex');
        const assistantHash = (await scrypt(assistantPassword, assistantSalt, 64)).toString('hex');
        const result = await run(
            'INSERT INTO users (username, password_hash, salt, avatar, role, is_banned, is_assistant) VALUES (?, ?, ?, NULL, ?, 0, 1)',
            [assistantUsername, assistantHash, assistantSalt, 'user']
        );
        assistantUserId = result.lastID;
    } else {
        assistantUserId = assistant.id;
    }
    const adminUsername = (process.env.ADMIN_USERNAME || 'admin').trim().slice(0, 24);
    const adminPassword = process.env.ADMIN_PASSWORD || 'admin123';
    let existingAdmin = await get('SELECT id FROM users WHERE lower(username) = lower(?)', [adminUsername]);
    if (!existingAdmin) {
        const adminSalt = crypto.randomBytes(16).toString('hex');
        const adminHash = (await scrypt(adminPassword, adminSalt, 64)).toString('hex');
        await run(
            'INSERT INTO users (username, password_hash, salt, avatar, role, is_banned) VALUES (?, ?, ?, NULL, ?, 0)',
            [adminUsername, adminHash, adminSalt, 'admin']
        );
    } else {
        await run("UPDATE users SET role = 'admin' WHERE id = ?", [existingAdmin.id]);
    }
}

const server = http.createServer(async (req, res) => {
    const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
    try {
        if (req.method === 'GET' && url.pathname === '/healthz') {
            await get('SELECT 1');
            res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
            res.end(JSON.stringify({ ok: true }));
            return;
        }
        if (url.pathname.startsWith('/api/')) return await handleApi(req, res, url);
        const relativePath = url.pathname === '/' ? 'index.html' : decodeURIComponent(url.pathname.slice(1));
        const filePath = path.resolve(__dirname, relativePath);
        if (!filePath.startsWith(`${__dirname}${path.sep}`)) return sendJson(res, 403, { error: 'Доступ запрещён' });
        const mimeTypes = {
            '.html': 'text/html; charset=utf-8',
            '.jpg': 'image/jpeg',
            '.png': 'image/png',
            '.css': 'text/css; charset=utf-8',
            '.js': 'text/javascript; charset=utf-8'
        };
        fs.readFile(filePath, (error, content) => {
            if (error) return sendJson(res, 404, { error: 'Файл не найден' });
            res.writeHead(200, {
                'Content-Type': mimeTypes[path.extname(filePath)] || 'application/octet-stream',
                'Access-Control-Allow-Origin': '*'
            });
            res.end(content);
        });
    } catch (error) {
        if (!res.headersSent) sendJson(res, error.status || 500, {
            error: error.status ? error.message : 'Внутренняя ошибка сервера'
        });
        if (!error.status) console.error(error);
    }
});

const wss = new WebSocketServer({
    server,
    verifyClient: (info, done) => {
        const url = new URL(info.req.url, `http://${info.req.headers.host || 'localhost'}`);
        const token = url.searchParams.get('token');
        getSession(token)
            .then(async (session) => {
                if (!isSessionValid(session)) {
                    done(false, 401, 'Требуется авторизация');
                    return;
                }
                info.req.authenticatedSession = session;
                info.req.authenticatedGroups = await all(
                    'SELECT group_id FROM group_members WHERE user_id = ?',
                    [session.id]
                );
                done(true);
            })
            .catch((error) => {
                console.error('Не удалось проверить сессию WebSocket:', error);
                done(false, 500, 'Ошибка проверки авторизации');
            });
    }
});
wss.on('connection', (ws, req) => {
    const session = req.authenticatedSession;
    ws.sessionToken = new URL(req.url, `http://${req.headers.host || 'localhost'}`).searchParams.get('token');
    ws.authenticated = Boolean(session);
    ws.assistantSession = Boolean(session && session.is_assistant);
    ws.groupIds = new Set();
    if (!session) {
        ws.close(1008, 'Требуется авторизация');
        return;
    }
    ws.userId = session.id;
    req.authenticatedGroups.forEach((group) => ws.groupIds.add(group.group_id));

    ws.on('message', async (data) => {
        if (!ws.authenticated) {
            ws.close(1008, 'Требуется авторизация');
            return;
        }
        let message;
        try {
            message = JSON.parse(data.toString());
        } catch {
            ws.send(JSON.stringify({ type: 'error', error: 'Некорректный формат сообщения' }));
            return;
        }
        if (ws.assistantSession) {
            ws.send(JSON.stringify({ type: 'error', error: 'Отвечайте через панель обращений помощника' }));
            return;
        }
        const groupId = Number(message.groupId) || null;
        const recipientId = Number(message.recipientId);
        const text = typeof message.text === 'string' ? message.text.trim() : '';
        if ((!groupId && (!Number.isInteger(recipientId) || recipientId <= 0 || recipientId === ws.userId))
            || (groupId && (!Number.isInteger(groupId) || groupId <= 0))
            || !text || text.length > 1000) {
            ws.send(JSON.stringify({ type: 'error', error: 'Проверь собеседника и текст сообщения' }));
            return;
        }
        try {
            const account = await get('SELECT id, is_banned FROM users WHERE id = ?', [ws.userId]);
            if (!account || account.is_banned) {
                ws.close(1008, 'Аккаунт заблокирован');
                return;
            }
            if (groupId) {
                if (!await get('SELECT 1 FROM group_members WHERE group_id = ? AND user_id = ?', [groupId, ws.userId])) {
                    ws.send(JSON.stringify({ type: 'error', error: 'Группа не найдена' }));
                    return;
                }
            } else {
                if (!await get('SELECT id FROM users WHERE id = ? AND is_assistant = 0', [recipientId])) {
                    ws.send(JSON.stringify({ type: 'error', error: 'Собеседник не найден' }));
                    return;
                }
                if (await get(`SELECT 1 FROM user_blocks WHERE
                    (blocker_id = ? AND blocked_id = ?) OR (blocker_id = ? AND blocked_id = ?)`,
                [ws.userId, recipientId, recipientId, ws.userId])) {
                    ws.send(JSON.stringify({ type: 'error', error: 'Нельзя отправить сообщение этому пользователю' }));
                    return;
                }
            }
            const result = await run(
                'INSERT INTO messages (sender_id, recipient_id, group_id, text) VALUES (?, ?, ?, ?)',
                [ws.userId, groupId ? ws.userId : recipientId, groupId, text]
            );
            const savedMessage = await publicMessageById(result.lastID);
            emitToConversation('chat-message', savedMessage);
        } catch (error) {
            console.error('Не удалось сохранить сообщение чата:', error);
            if (ws.readyState === ws.OPEN) {
                ws.send(JSON.stringify({ type: 'error', error: 'Не удалось отправить сообщение' }));
            }
        }
    });
});

initializeDatabase().then(() => {
    server.listen(PORT, '0.0.0.0', () => console.log(`Приложение запущено на порту ${PORT}`));
}).catch((error) => {
    console.error('Не удалось подготовить базу данных:', error);
    process.exitCode = 1;
});
