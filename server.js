'use strict';

const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const express = require('express');

/* ---------- SQLite có sẵn trong Node.js (không cần cài thêm gói nào) ---------- */
let DatabaseSync;
try {
    ({ DatabaseSync } = require('node:sqlite'));
} catch (e) {
    console.error('Node.js của bạn quá cũ, không có module node:sqlite. Cài Node.js bản LTS mới (22 trở lên) từ nodejs.org rồi chạy lại.');
    process.exit(1);
}

/* ---------- Nạp .env (không cần thư viện ngoài) ---------- */
(function loadEnv() {
    const file = path.join(__dirname, '.env');
    if (!fs.existsSync(file)) return;
    for (const line of fs.readFileSync(file, 'utf8').split(/\r?\n/)) {
        const m = line.match(/^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$/);
        if (!m || line.trim().startsWith('#')) continue;
        let v = m[2];
        if ((v.startsWith('"') && v.endsWith('"')) || (v.startsWith("'") && v.endsWith("'"))) v = v.slice(1, -1);
        if (process.env[m[1]] === undefined) process.env[m[1]] = v;
    }
})();

const env = process.env;
const PORT = Number(env.PORT) || 3000;
const HOST = env.HOST || '127.0.0.1'; // đặt HOST=0.0.0.0 nếu người tham gia dùng máy khác trong mạng nội bộ

/* ---------- Cơ sở dữ liệu SQLite: một tệp duy nhất ---------- */
const DB_FILE = path.resolve(__dirname, env.DB_FILE || path.join('data', 'research.db'));
fs.mkdirSync(path.dirname(DB_FILE), { recursive: true });

const db = new DatabaseSync(DB_FILE);
db.exec('PRAGMA busy_timeout = 5000;');

/* Nâng cấp cơ sở dữ liệu cũ (tạo trước khi có sự kiện login_success): SQLite không sửa được ràng buộc CHECK,
   nên tạo lại bảng và chép dữ liệu cũ sang, không mất dòng nào. */
const oldTable = db.prepare("SELECT sql FROM sqlite_master WHERE type='table' AND name='event_logs'").get();
const needMigrate = oldTable && !oldTable.sql.includes("'login_success'");
if (needMigrate) {
    console.log('=> Nâng cấp bảng event_logs (thêm sự kiện đăng nhập thành công)...');
    db.exec('BEGIN');
    try {
        db.exec('DROP INDEX IF EXISTS IX_event_logs_session');
        db.exec('DROP INDEX IF EXISTS IX_event_logs_participant');
        db.exec('ALTER TABLE event_logs RENAME TO event_logs_old');
    } catch (e) { db.exec('ROLLBACK'); throw e; }
}

db.exec(`
    CREATE TABLE IF NOT EXISTS event_logs (
        id                  INTEGER PRIMARY KEY AUTOINCREMENT,
        participant_code    TEXT    NOT NULL,                 -- mã ẩn danh: P01, P02...
        session_id          TEXT    NOT NULL,                 -- 1 lượt làm tác vụ
        condition_type      TEXT    NOT NULL CHECK (condition_type IN ('V1','V2')),
        test_order          TEXT    NOT NULL CHECK (test_order IN ('V1_FIRST','V2_FIRST')),
        task_id             TEXT    NOT NULL CHECK (task_id IN ('TASK_A','TASK_B')),
        event_type          TEXT    NOT NULL CHECK (event_type IN (
                                'login_success','session_started','session_warning_shown','first_action','session_extended',
                                'draft_saved','session_expired','session_restored','task_completed','questionnaire_submitted')),
        client_time         TEXT    NOT NULL,                 -- thời điểm sự kiện (máy người tham gia), ISO 8601 UTC
        expiry_at           TEXT,                             -- thời điểm phiên dự kiến hết hạn, ISO 8601 UTC
        fields_entered      INTEGER NOT NULL DEFAULT 0,
        fields_saved        INTEGER NOT NULL DEFAULT 0,
        fields_lost         INTEGER NOT NULL DEFAULT 0,
        fields_restored     INTEGER NOT NULL DEFAULT 0,
        fields_reentered    INTEGER NOT NULL DEFAULT 0,
        first_action        TEXT    CHECK (first_action IN ('extend','save_draft','submit','none')),
        reaction_time_ms    INTEGER,
        awareness_score     INTEGER CHECK (awareness_score    BETWEEN 1 AND 5),
        confidence_score    INTEGER CHECK (confidence_score   BETWEEN 1 AND 5),
        pressure_score      INTEGER CHECK (pressure_score     BETWEEN 1 AND 5),
        satisfaction_score  INTEGER CHECK (satisfaction_score BETWEEN 1 AND 5),
        created_at          TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
    );
    CREATE INDEX IF NOT EXISTS IX_event_logs_session     ON event_logs (session_id, client_time);
    CREATE INDEX IF NOT EXISTS IX_event_logs_participant ON event_logs (participant_code, condition_type);
`);

if (needMigrate) {
    try {
        const cols = `id, participant_code, session_id, condition_type, test_order, task_id, event_type, client_time,
            expiry_at, fields_entered, fields_saved, fields_lost, fields_restored, fields_reentered, first_action,
            reaction_time_ms, awareness_score, confidence_score, pressure_score, satisfaction_score, created_at`;
        db.exec(`INSERT INTO event_logs (${cols}) SELECT ${cols} FROM event_logs_old`);
        const a = db.prepare('SELECT COUNT(*) AS n FROM event_logs_old').get().n;
        const b = db.prepare('SELECT COUNT(*) AS n FROM event_logs').get().n;
        if (a !== b) throw new Error(`Số dòng sau nâng cấp không khớp (${a} → ${b})`);
        db.exec('DROP TABLE event_logs_old');
        db.exec('COMMIT');
        console.log(`=> Nâng cấp xong, giữ nguyên ${b} dòng dữ liệu cũ.`);
    } catch (e) {
        db.exec('ROLLBACK');
        console.error('Nâng cấp cơ sở dữ liệu thất bại, đã hoàn tác:', e.message);
        process.exit(1);
    }
}

const insertStmt = db.prepare(`
    INSERT INTO event_logs
        (participant_code, session_id, condition_type, test_order, task_id, event_type,
         client_time, expiry_at, fields_entered, fields_saved, fields_lost, fields_restored,
         fields_reentered, first_action, reaction_time_ms, awareness_score, confidence_score,
         pressure_score, satisfaction_score)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
`);
const countStmt = db.prepare('SELECT COUNT(*) AS n FROM event_logs');

console.log('=> Cơ sở dữ liệu SQLite:', DB_FILE);

/* ---------- Xác thực cho trang Nhật ký Nghiên cứu ---------- */
function sha(s) { return crypto.createHash('sha256').update(String(s)).digest(); }

function adminAuth(req, res, next) {
    const user = env.ADMIN_USER || 'researcher';
    const pass = env.ADMIN_PASS;
    if (!pass) {
        return res.status(503).type('text/plain').send('Chưa cấu hình ADMIN_PASS trong .env nên trang Nhật ký Nghiên cứu bị khóa.');
    }
    const header = req.headers.authorization || '';
    if (header.startsWith('Basic ')) {
        const decoded = Buffer.from(header.slice(6), 'base64').toString('utf8');
        const i = decoded.indexOf(':');
        const u = decoded.slice(0, i);
        const p = decoded.slice(i + 1);
        const okU = crypto.timingSafeEqual(sha(u), sha(user));
        const okP = crypto.timingSafeEqual(sha(p), sha(pass));
        if (i >= 0 && okU && okP) return next();
    }
    res.set('WWW-Authenticate', 'Basic realm="Nhat ky Nghien cuu", charset="UTF-8"');
    return res.status(401).type('text/plain').send('Cần đăng nhập để xem Nhật ký Nghiên cứu.');
}

const app = express();
app.disable('x-powered-by');
app.use(express.json({ limit: '20kb' }));

// Phải đặt TRƯỚC express.static, nếu không logs.html vẫn mở được không cần đăng nhập.
app.use(['/logs.html', '/api/logs', '/api/export.csv', '/api/health'], adminAuth);
app.use(express.static(path.join(__dirname, 'public')));

/* ---------- Kiểm tra dữ liệu đầu vào ---------- */
class BadRequest extends Error { }

const EVENTS = new Set([
    'login_success', 'session_started', 'session_warning_shown', 'first_action', 'session_extended',
    'draft_saved', 'session_expired', 'session_restored', 'task_completed', 'questionnaire_submitted'
]);
const CONDITIONS = new Set(['V1', 'V2']);
const ORDERS = new Set(['V1_FIRST', 'V2_FIRST']);
const TASKS = new Set(['TASK_A', 'TASK_B']);
const FIRST_ACTIONS = new Set(['extend', 'save_draft', 'submit', 'none']);

function str(v, name, re) {
    if (typeof v !== 'string' || !re.test(v)) throw new BadRequest(`Giá trị không hợp lệ: ${name}`);
    return v;
}
function oneOf(v, name, set) {
    if (!set.has(v)) throw new BadRequest(`Giá trị không hợp lệ: ${name}`);
    return v;
}
function int(v, name, min, max, dflt) {
    if (v === undefined || v === null || v === '') return dflt;
    const n = Number(v);
    if (!Number.isInteger(n) || n < min || n > max) throw new BadRequest(`Giá trị không hợp lệ: ${name}`);
    return n;
}
// Nhận mili-giây, trả về chuỗi ISO 8601 UTC (sắp xếp theo chữ cái cũng đúng thứ tự thời gian)
function isoDate(v, name, required) {
    if (v === undefined || v === null || v === '') {
        if (required) throw new BadRequest(`Thiếu dữ liệu: ${name}`);
        return null;
    }
    const ms = Number(v);
    if (!Number.isFinite(ms) || ms < 1577836800000 || ms > 4102444800000) throw new BadRequest(`Giá trị không hợp lệ: ${name}`);
    return new Date(ms).toISOString();
}

/* ---------- Ghi nhật ký ---------- */
app.post('/api/log-event', (req, res) => {
    try {
        const b = req.body || {};
        const row = [
            str(b.participant_code, 'participant_code', /^[A-Za-z0-9_-]{1,20}$/),
            str(b.session_id, 'session_id', /^[A-Za-z0-9_-]{1,40}$/),
            oneOf(b.condition_type, 'condition_type', CONDITIONS),
            oneOf(b.test_order, 'test_order', ORDERS),
            oneOf(b.task_id, 'task_id', TASKS),
            oneOf(b.event_type, 'event_type', EVENTS),
            isoDate(b.client_time_ms, 'client_time_ms', true),
            isoDate(b.expiry_at_ms, 'expiry_at_ms', false),
            int(b.fields_entered, 'fields_entered', 0, 100, 0),
            int(b.fields_saved, 'fields_saved', 0, 100, 0),
            int(b.fields_lost, 'fields_lost', 0, 100, 0),
            int(b.fields_restored, 'fields_restored', 0, 100, 0),
            int(b.fields_reentered, 'fields_reentered', 0, 100, 0),
            b.first_action == null ? null : oneOf(b.first_action, 'first_action', FIRST_ACTIONS),
            int(b.reaction_time_ms, 'reaction_time_ms', 0, 3600000, null),
            int(b.awareness_score, 'awareness_score', 1, 5, null),
            int(b.confidence_score, 'confidence_score', 1, 5, null),
            int(b.pressure_score, 'pressure_score', 1, 5, null),
            int(b.satisfaction_score, 'satisfaction_score', 1, 5, null)
        ];

        const r = insertStmt.run(...row);
        res.json({ success: true, id: Number(r.lastInsertRowid) });
    } catch (err) {
        if (err instanceof BadRequest) {
            return res.status(400).json({ success: false, error: err.message });
        }
        console.error('Lỗi lưu nhật ký:', err.message);
        res.status(500).json({ success: false, error: 'Không ghi được vào cơ sở dữ liệu: ' + err.message });
    }
});

/* ---------- Kịch bản theo lượt ---------- */
const SCENARIOS = {
    completed_in_time: `SELECT session_id FROM event_logs WHERE event_type = 'task_completed'
                        EXCEPT SELECT session_id FROM event_logs WHERE event_type = 'session_expired'`,
    expired_with_draft: `SELECT session_id FROM event_logs WHERE event_type = 'session_expired' AND fields_saved > 0`,
    expired_no_draft: `SELECT session_id FROM event_logs WHERE event_type = 'session_expired'
                       EXCEPT SELECT session_id FROM event_logs WHERE event_type = 'session_expired' AND fields_saved > 0`,
    extended: `SELECT session_id FROM event_logs WHERE event_type = 'session_extended'`,
    incomplete: `SELECT session_id FROM event_logs WHERE event_type = 'session_started'
                 EXCEPT SELECT session_id FROM event_logs WHERE event_type = 'task_completed'`
};

/* ---------- Truy vấn nhật ký (có lọc) ---------- */
function runQuery(q, limit) {
    const where = [];
    const params = [];
    if (q.condition) { where.push('condition_type = ?'); params.push(String(q.condition)); }
    if (q.event) { where.push('event_type = ?'); params.push(String(q.event)); }
    if (q.task) { where.push('task_id = ?'); params.push(String(q.task)); }
    if (q.session) { where.push('session_id = ?'); params.push(String(q.session)); }
    if (q.scenario) {
        // Kịch bản được suy ra theo từng lượt (session_id). Chỉ dùng điều kiện cố định trong danh sách, không nhận SQL từ người dùng.
        const sc = SCENARIOS[String(q.scenario)];
        if (!sc) throw new BadRequest('Giá trị không hợp lệ: kịch bản');
        where.push(`session_id IN (${sc})`);
    }
    if (q.participant) {
        where.push('participant_code LIKE ?');
        params.push('%' + String(q.participant).replace(/[%_]/g, '') + '%');
    }
    const text = `SELECT * FROM event_logs ${where.length ? 'WHERE ' + where.join(' AND ') : ''} ORDER BY client_time DESC, id DESC LIMIT ?`;
    return db.prepare(text).all(...params, limit);
}

app.get('/api/logs', (req, res) => {
    try {
        const limit = Math.min(Math.max(parseInt(req.query.limit, 10) || 5000, 1), 20000);
        res.json(runQuery(req.query, limit));
    } catch (err) {
        if (err instanceof BadRequest) return res.status(400).json({ error: err.message });
        console.error('Lỗi đọc nhật ký:', err.message);
        res.status(500).json({ error: err.message });
    }
});

/* ---------- Xuất CSV dữ liệu thô ---------- */
const CSV_COLUMNS = [
    'id', 'participant_code', 'session_id', 'condition_type', 'test_order', 'task_id', 'event_type',
    'client_time', 'expiry_at', 'fields_entered', 'fields_saved', 'fields_lost', 'fields_restored',
    'fields_reentered', 'first_action', 'reaction_time_ms', 'awareness_score', 'confidence_score',
    'pressure_score', 'satisfaction_score', 'created_at'
];

function csvCell(v) {
    if (v === null || v === undefined) return '';
    let s = String(v);
    if (/^[=+\-@\t\r]/.test(s)) s = "'" + s; // chống chèn công thức CSV khi mở bằng Excel
    return /[",\r\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s;
}

app.get('/api/export.csv', (req, res) => {
    try {
        const rows = runQuery(req.query, 100000);
        const lines = [CSV_COLUMNS.join(',')];
        for (const r of rows) lines.push(CSV_COLUMNS.map(c => csvCell(r[c])).join(','));
        res.set({
            'Content-Type': 'text/csv; charset=utf-8',
            'Content-Disposition': 'attachment; filename="research_logs.csv"',
            'X-Row-Count': String(rows.length)
        });
        res.send('\uFEFF' + lines.join('\r\n') + '\r\n'); // BOM để Excel đọc đúng UTF-8
    } catch (err) {
        if (err instanceof BadRequest) return res.status(400).type('text/plain').send(err.message);
        console.error('Lỗi xuất CSV:', err.message);
        res.status(500).type('text/plain').send('Lỗi xuất CSV: ' + err.message);
    }
});

/* ---------- Xóa và khôi phục toàn bộ nhật ký (cần đăng nhập) ----------
   Trước khi xóa: (1) chụp một bản sao đầy đủ cơ sở dữ liệu vào data/backups/ (tệp, giữ vĩnh viễn);
   (2) chép các dòng sang bảng event_logs_backup để khôi phục 1 lần bấm. Cả hai làm TRƯỚC khi xóa;
   nếu bước nào lỗi thì không xóa gì. Bản sao trong bảng chỉ giữ lần xóa gần nhất; các tệp thì giữ hết. */
const BACKUP_DIR = path.join(path.dirname(DB_FILE), 'backups');
db.exec(`CREATE TABLE IF NOT EXISTS log_backup_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1), backed_up_at TEXT NOT NULL, row_count INTEGER NOT NULL,
    file TEXT, restored_at TEXT)`);

function requireJson(req, res, next) {
    // Chặn gửi biểu mẫu chéo trang: chỉ chấp nhận JSON.
    if (!req.is('application/json')) return res.status(415).json({ success: false, error: 'Cần định dạng dữ liệu application/json' });
    next();
}
function backupTableExists() {
    return !!db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='event_logs_backup'").get();
}

app.get('/api/logs/backup-info', (req, res) => {
    const meta = db.prepare('SELECT * FROM log_backup_meta WHERE id = 1').get();
    const has = backupTableExists() && meta;
    res.json({
        current_rows: Number(countStmt.get().n),
        backup_exists: !!has,
        backup_rows: has ? Number(meta.row_count) : 0,
        backed_up_at: has ? meta.backed_up_at : null,
        restored_at: has ? meta.restored_at : null,
        file: has ? meta.file : null
    });
});

app.post('/api/logs/clear', requireJson, (req, res) => {
    if (!req.body || req.body.confirm !== 'XOA') {
        return res.status(400).json({ success: false, error: 'Thiếu xác nhận (cần nhập "XOA").' });
    }
    const n = Number(countStmt.get().n);
    if (n === 0) return res.status(409).json({ success: false, error: 'Bảng nhật ký đang trống, không có gì để xóa.' });
    const stamp = new Date().toISOString().replace(/[-:T]/g, '').slice(0, 14);
    const file = `research_${stamp}.db`;
    try {
        fs.mkdirSync(BACKUP_DIR, { recursive: true });
        const target = path.join(BACKUP_DIR, file).replace(/'/g, "''");
        db.exec(`VACUUM INTO '${target}'`);                       // (1) bản sao tệp, không nằm trong giao dịch
        db.exec('BEGIN');
        try {
            db.exec('DROP TABLE IF EXISTS event_logs_backup');
            db.exec('CREATE TABLE event_logs_backup AS SELECT * FROM event_logs');   // (2) bản sao trong CSDL
            const copied = Number(db.prepare('SELECT COUNT(*) AS n FROM event_logs_backup').get().n);
            if (copied !== n) throw new Error(`Sao lưu không khớp (${copied}/${n}); không xóa.`);
            db.prepare(`INSERT INTO log_backup_meta (id, backed_up_at, row_count, file, restored_at)
                        VALUES (1, ?, ?, ?, NULL)
                        ON CONFLICT(id) DO UPDATE SET backed_up_at = excluded.backed_up_at,
                        row_count = excluded.row_count, file = excluded.file, restored_at = NULL`)
              .run(new Date().toISOString(), n, file);
            db.exec('DELETE FROM event_logs');
            db.exec('COMMIT');
        } catch (e) { db.exec('ROLLBACK'); throw e; }
        res.json({ success: true, deleted: n, backup_file: path.join('backups', file) });
    } catch (err) {
        console.error('Xóa nhật ký lỗi, không có dòng nào bị xóa:', err.message);
        res.status(500).json({ success: false, error: 'Không xóa được (dữ liệu giữ nguyên): ' + err.message });
    }
});

app.post('/api/logs/restore', requireJson, (req, res) => {
    if (!req.body || req.body.confirm !== 'KHOI PHUC') {
        return res.status(400).json({ success: false, error: 'Thiếu xác nhận (cần nhập "KHOI PHUC").' });
    }
    const meta = db.prepare('SELECT * FROM log_backup_meta WHERE id = 1').get();
    if (!meta || !backupTableExists()) return res.status(404).json({ success: false, error: 'Không có bản sao nào để khôi phục.' });
    const cur = Number(countStmt.get().n);
    if (cur > 0) {
        return res.status(409).json({ success: false, error: `Bảng nhật ký đang có ${cur} dòng. Chỉ khôi phục khi bảng trống, để không trùng lặp hay ghi đè dữ liệu mới. Hãy xuất CSV rồi xóa nhật ký trước nếu thật sự cần.` });
    }
    try {
        db.exec('BEGIN');
        try {
            db.exec('INSERT INTO event_logs SELECT * FROM event_logs_backup');
            const back = Number(countStmt.get().n);
            if (back !== Number(meta.row_count)) throw new Error(`Khôi phục không khớp (${back}/${meta.row_count}).`);
            db.prepare('UPDATE log_backup_meta SET restored_at = ? WHERE id = 1').run(new Date().toISOString());
            db.exec('COMMIT');
        } catch (e) { db.exec('ROLLBACK'); throw e; }
        res.json({ success: true, restored: Number(meta.row_count) });
    } catch (err) {
        console.error('Khôi phục nhật ký lỗi:', err.message);
        res.status(500).json({ success: false, error: 'Không khôi phục được: ' + err.message });
    }
});

/* ---------- Xóa nhật ký THEO MÃ người tham gia (cần đăng nhập) ----------
   Dùng để loại các mã thử nghiệm/gõ nhầm (ví dụ P60, P069) mà không đụng đến P01–P20.
   Trước khi xóa luôn chụp bản sao tệp vào data/backups/ (giữ vĩnh viễn) và chép các dòng sang bảng event_logs_code_backup để khôi phục được. */
db.exec(`CREATE TABLE IF NOT EXISTS log_code_deletions (
    batch_id INTEGER PRIMARY KEY AUTOINCREMENT, deleted_at TEXT NOT NULL, codes TEXT NOT NULL,
    row_count INTEGER NOT NULL, file TEXT, restored_at TEXT)`);
function evCols() { return db.prepare('PRAGMA table_info(event_logs)').all().map(c => c.name); }
function ensureCodeBackupTable() {
    if (!db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='event_logs_code_backup'").get()) {
        db.exec('CREATE TABLE event_logs_code_backup AS SELECT 0 AS batch_id, * FROM event_logs WHERE 0');
    }
}
function lastCodeBatch() {
    return db.prepare('SELECT * FROM log_code_deletions WHERE restored_at IS NULL ORDER BY batch_id DESC LIMIT 1').get();
}
app.get('/api/logs/codes', (req, res) => {
    const rows = db.prepare(`SELECT COALESCE(participant_code,'') AS code, COUNT(*) AS n,
                             COUNT(DISTINCT session_id) AS sessions
                             FROM event_logs GROUP BY participant_code ORDER BY participant_code`).all();
    res.json({ codes: rows.map(r => ({ code: r.code, rows: Number(r.n), sessions: Number(r.sessions) })) });
});

app.post('/api/logs/delete-by-code', requireJson, (req, res) => {
    const b = req.body || {};
    if (b.confirm !== 'XOA') return res.status(400).json({ success: false, error: 'Thiếu xác nhận (cần nhập "XOA").' });
    if (!Array.isArray(b.codes) || b.codes.length === 0 || b.codes.length > 200) {
        return res.status(400).json({ success: false, error: 'Cần danh sách mã (1–200 mã).' });
    }
    const codes = [...new Set(b.codes.map(c => String(c).trim()))];
    if (!codes.every(c => /^[A-Za-z0-9_-]{1,32}$/.test(c))) {
        return res.status(400).json({ success: false, error: 'Mã chỉ được gồm chữ, số, gạch dưới hoặc gạch ngang (tối đa 32 ký tự).' });
    }
    try {
        const ph = codes.map(() => '?').join(',');
        const n = Number(db.prepare(`SELECT COUNT(*) AS n FROM event_logs WHERE participant_code IN (${ph})`).get(...codes).n);
        if (n === 0) return res.status(409).json({ success: false, error: 'Không có dòng nào thuộc các mã đã chọn.' });
        const stamp = new Date().toISOString().replace(/[-:T]/g, '').slice(0, 14);
        const file = `research_before_delete_codes_${stamp}.db`;
        fs.mkdirSync(BACKUP_DIR, { recursive: true });
        db.exec(`VACUUM INTO '${path.join(BACKUP_DIR, file).replace(/'/g, "''")}'`);
        db.exec('BEGIN');
        try {
            ensureCodeBackupTable();
            const meta = db.prepare('INSERT INTO log_code_deletions (deleted_at, codes, row_count, file) VALUES (?,?,?,?)')
                           .run(new Date().toISOString(), codes.join(','), n, file);
            const batchId = Number(meta.lastInsertRowid);
            db.prepare(`INSERT INTO event_logs_code_backup SELECT ?, * FROM event_logs WHERE participant_code IN (${ph})`).run(batchId, ...codes);
            const copied = Number(db.prepare('SELECT COUNT(*) AS n FROM event_logs_code_backup WHERE batch_id = ?').get(batchId).n);
            if (copied !== n) throw new Error(`Sao lưu không khớp (${copied}/${n}); không xóa.`);
            const r = db.prepare(`DELETE FROM event_logs WHERE participant_code IN (${ph})`).run(...codes);
            if (Number(r.changes) !== n) throw new Error(`Số dòng xóa không khớp (${r.changes}/${n}).`);
            db.exec('COMMIT');
        } catch (e) { db.exec('ROLLBACK'); throw e; }
        res.json({ success: true, deleted: n, codes, backup_file: path.join('backups', file) });
    } catch (err) {
        console.error('Xóa theo mã lỗi:', err.message);
        res.status(500).json({ success: false, error: 'Không xóa được (dữ liệu giữ nguyên): ' + err.message });
    }
});

app.get('/api/logs/code-deletions', (req, res) => {
    const b = lastCodeBatch();
    res.json({ available: !!b, batch: b ? { batch_id: Number(b.batch_id), deleted_at: b.deleted_at,
        codes: b.codes.split(','), row_count: Number(b.row_count) } : null,
        current_rows: Number(countStmt.get().n) });
});

app.post('/api/logs/restore-codes', requireJson, (req, res) => {
    if (!req.body || req.body.confirm !== 'KHOI PHUC') {
        return res.status(400).json({ success: false, error: 'Thiếu xác nhận (cần nhập "KHOI PHUC").' });
    }
    const b = lastCodeBatch();
    if (!b) return res.status(404).json({ success: false, error: 'Không có lần xóa theo mã nào để khôi phục.' });
    try {
        const cols = evCols().map(c => `"${c}"`).join(',');
        db.exec('BEGIN');
        try {
            const before = Number(countStmt.get().n);
            db.prepare(`INSERT INTO event_logs (${cols}) SELECT ${cols} FROM event_logs_code_backup WHERE batch_id = ?`).run(Number(b.batch_id));
            const added = Number(countStmt.get().n) - before;
            if (added !== Number(b.row_count)) throw new Error(`Khôi phục không khớp (${added}/${b.row_count}).`);
            db.prepare('UPDATE log_code_deletions SET restored_at = ? WHERE batch_id = ?').run(new Date().toISOString(), Number(b.batch_id));
            db.prepare('DELETE FROM event_logs_code_backup WHERE batch_id = ?').run(Number(b.batch_id));
            db.exec('COMMIT');
        } catch (e) { db.exec('ROLLBACK'); throw e; }
        res.json({ success: true, restored: Number(b.row_count), codes: b.codes.split(',') });
    } catch (err) {
        console.error('Khôi phục theo mã lỗi:', err.message);
        res.status(500).json({ success: false, error: 'Không khôi phục được (dữ liệu giữ nguyên): ' + err.message });
    }
});

/* ---------- Kiểm tra trạng thái máy chủ (cần đăng nhập) ---------- */
app.get('/api/health', (req, res) => {
    try {
        res.json({ server: true, db: true, rows: Number(countStmt.get().n), file: path.basename(DB_FILE) });
    } catch (err) {
        res.status(500).json({ server: true, db: false, error: err.message });
    }
});

/* ---------- Xử lý lỗi chung (JSON hỏng, v.v.) ---------- */
app.use((err, req, res, next) => {
    if (res.headersSent) return next(err);
    const status = err.status || err.statusCode || 500;
    res.status(status).json({ success: false, error: status === 400 ? 'Dữ liệu JSON không hợp lệ' : 'Lỗi máy chủ' });
});

const server = app.listen(PORT, HOST, () => {
    console.log(`Máy chủ đang chạy tại: http://${HOST === '0.0.0.0' ? 'localhost' : HOST}:${PORT}`);
});

/* ---------- Đóng gọn khi nhấn Ctrl+C ---------- */
function shutdown() {
    server.close(() => {
        try { db.close(); } catch (e) { /* đã đóng */ }
        process.exit(0);
    });
    setTimeout(() => process.exit(0), 2000).unref();
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
