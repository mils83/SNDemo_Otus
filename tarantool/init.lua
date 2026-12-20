-- Tarantool: хранилище сообщений диалогов и UDF (ДЗ «Применение In-Memory СУБД»).
-- Python ходит только через процедуры dialog_send/dialog_list/dialog_import/
-- dialog_count; прямых операций со space'ами из приложения нет.
-- read_state/counter_outbox — локальная транзакция SAGA чата: outbox
-- накапливает инкременты/декременты unread, relay доставляет их в counter.
local json = require('json')
local uuid = require('uuid')

box.cfg{
    listen = 3301,
    wal_mode = 'write',
    work_dir = '/var/lib/tarantool',
}

local function dialog_id(a, b)
    local lo, hi = a, b
    if lo > hi then
        lo, hi = hi, lo
    end
    return lo .. ':' .. hi
end

if box.space.messages == nil then
    local space = box.schema.space.create('messages', { engine = 'memtx' })
    space:format({
        { name = 'id', type = 'unsigned' },
        { name = 'dialog_id', type = 'string' },
        { name = 'sender_id', type = 'unsigned' },
        { name = 'recipient_id', type = 'unsigned' },
        { name = 'text', type = 'string' },
        { name = 'created_at', type = 'number' },
    })
    space:create_index('primary', { parts = { { 1, 'unsigned' } } })
    space:create_index('dialog', {
        parts = { { 2, 'string' }, { 1, 'unsigned' } },
        unique = false,
    })
end
local messages = box.space.messages

-- Вторичный индекс для dialog_unread_all: все полученные пользователем
-- сообщения. На существующем volume индекса ещё нет — создаём идемпотентно.
if messages.index.recipient == nil then
    messages:create_index('recipient', {
        parts = { { 4, 'unsigned' }, { 1, 'unsigned' } },
        unique = false,
    })
end

box.schema.sequence.create('message_id', { if_not_exists = true })
box.schema.sequence.create('counter_outbox_id', { if_not_exists = true })

-- read_state: прочитанное по диалогу. История без строки считается
-- прочитанной: baseline при первой операции = максимум id в диалоге.
if box.space.read_state == nil then
    local space = box.schema.space.create('read_state', { engine = 'memtx' })
    space:format({
        { name = 'user_id', type = 'unsigned' },
        { name = 'dialog_id', type = 'string' },
        { name = 'last_read_id', type = 'unsigned' },
        { name = 'updated_at', type = 'number' },
    })
    space:create_index('primary', {
        parts = { { 1, 'unsigned' }, { 2, 'string' } },
    })
end
local read_state = box.space.read_state

-- counter_outbox: события для counter. payload — JSON с operations и
-- idempotency_key; статусы pending/sent/failed, next_attempt_at — unix time,
-- 0 означает «можно отправлять сразу».
if box.space.counter_outbox == nil then
    local space = box.schema.space.create('counter_outbox', { engine = 'memtx' })
    space:format({
        { name = 'id', type = 'unsigned' },
        { name = 'event_key', type = 'string' },
        { name = 'payload', type = 'string' },
        { name = 'status', type = 'string' },
        { name = 'attempts', type = 'unsigned' },
        { name = 'next_attempt_at', type = 'number' },
        { name = 'last_error', type = 'string' },
        { name = 'created_at', type = 'number' },
    })
    space:create_index('primary', {
        parts = { { 1, 'unsigned' } },
        sequence = 'counter_outbox_id',
    })
    space:create_index('status', {
        parts = { { 4, 'string' }, { 6, 'number' } },
        unique = false,
    })
end
local counter_outbox = box.space.counter_outbox

local function dialog_max_id(dialog)
    for _, row in messages.index.dialog:pairs({ dialog },
            { iterator = 'REQ' }) do
        return row.id
    end
    return 0
end

-- Возвращает существующую строку read_state или создаёт её с baseline =
-- текущий максимум диалога. Внутри транзакции изменения видны самому
-- transaction'у, поэтому повторный get вернёт только что вставленную строку.
local function ensure_read_state(user_id, dialog)
    local row = read_state:get({ user_id, dialog })
    if row ~= nil then
        return row
    end
    local baseline = dialog_max_id(dialog)
    read_state:insert({ user_id, dialog, baseline, os.time() })
    return read_state:get({ user_id, dialog })
end

-- Одна outbox-строка на событие: +delta/-delta для unread:{user}:{dialog}
-- и unread:{user}:total. event_key и idempotency_key — один и тот же uuid.
local function enqueue_unread(user_id, dialog, delta, created_at)
    local event_key = tostring(uuid.new())
    local outbox_id = box.sequence.counter_outbox_id:next()
    local payload = json.encode({
        idempotency_key = event_key,
        operations = {
            {
                namespace = 'unread',
                key = user_id .. ':' .. dialog,
                delta = delta,
            },
            {
                namespace = 'unread',
                key = user_id .. ':total',
                delta = delta,
            },
        },
    })
    counter_outbox:insert({
        outbox_id, event_key, payload, 'pending', 0, 0, '', created_at,
    })
    return outbox_id
end

local function dialog_send(sender, recipient, text)
    if sender == recipient then
        return { ok = false, error = 'self' }
    end
    local dialog = dialog_id(sender, recipient)
    -- Сообщение и outbox фиксируются атомарно: получатель увидит unread
    -- ровно тогда, когда сообщение уже сохранено. read_state получателя
    -- создаётся до вставки, поэтому baseline не включает новое сообщение.
    return box.atomic(function()
        ensure_read_state(recipient, dialog)
        local id = box.sequence.message_id:next()
        -- created_at фиксируем один раз: то же значение уходит в space и
        -- клиенту, чтобы ответ 201 не разошёлся со строкой на границе секунды.
        local created_at = os.time()
        messages:insert({
            id,
            dialog,
            sender,
            recipient,
            text or '',
            created_at,
        })
        local outbox_id = enqueue_unread(recipient, dialog, 1, created_at)
        return { ok = true, id = id, created_at = created_at,
                 outbox_id = outbox_id }
    end)
end

-- Новые сообщения первыми (newest-first). limit/before_id — курсорная
-- пагинация: before_id отсекает уже выданное (id >= before_id), а чтение
-- limit + 1 строки позволяет клиенту вычислить has_more. Без limit
-- возвращается весь диалог.
--
-- Ограничение стенда: это REQ-скан индекса dialog от новых плюс фильтр
-- row.id < before_id. Глубокая страница стоит O(offset), а полный старый
-- list (фасад собирает его страницами) — O(n^2) по сообщениям диалога.
-- Seek по before_id без схемных изменений невозможен: в memtx один
-- REQ-индекс (dialog_id, id), descending-индекса нет. Продакшн-путь —
-- отдельный descending index по (dialog_id, id) или vshard.
local function dialog_list(a, b, limit, before_id)
    local result = {}
    local max_rows = limit and (limit + 1) or nil
    for _, row in messages.index.dialog:pairs({ dialog_id(a, b) },
            { iterator = 'REQ' }) do
        if before_id == nil or row.id < before_id then
            table.insert(result, {
                id = row.id,
                ['from'] = tostring(row.sender_id),
                to = tostring(row.recipient_id),
                text = row.text,
                created_at = row.created_at,
            })
            if max_rows ~= nil and #result >= max_rows then
                break
            end
        end
    end
    if limit ~= nil and #result > limit then
        result[#result] = nil
    end
    return result
end

local function dialog_import(rows)
    local imported = 0
    local max_id = 0
    for _, row in ipairs(rows) do
        -- Канонический ключ всегда вычисляем сами: внешний dialog_id
        -- мог бы не совпасть с парой и «спрятать» сообщение от dialog_list.
        messages:replace({
            row.id,
            dialog_id(row.sender, row.recipient),
            row.sender,
            row.recipient,
            row.text or '',
            row.created_at or os.time(),
        })
        imported = imported + 1
        if row.id > max_id then
            max_id = row.id
        end
    end
    if max_id > 0 then
        local current = box.sequence.message_id:current() or 0
        if max_id > current then
            box.sequence.message_id:set(max_id)
        end
    end
    return { ok = true, imported = imported }
end

local function dialog_count()
    return { count = messages:len() }
end

local function dialog_has(id)
    return { exists = messages:get(id) ~= nil }
end

-- Отметка прочитанного. last_read_id=nil — отметить весь текущий диалог;
-- явный id обязан принадлежать диалогу, иначе not_in_dialog. k считается
-- только по сообщениям собеседника в диапазоне (prev, new], поэтому
-- повторная отметка того же диапазона даёт marked=0 и не создаёт outbox.
local function dialog_mark_read(user, peer, last_read_id)
    local dialog = dialog_id(user, peer)
    if last_read_id ~= nil then
        local message = messages:get({ last_read_id })
        if message == nil or message.dialog_id ~= dialog then
            return { ok = false, error = 'not_in_dialog' }
        end
    end
    return box.atomic(function()
        local state = ensure_read_state(user, dialog)
        local max_id = dialog_max_id(dialog)
        local new_id = last_read_id
        if new_id == nil then
            new_id = max_id
        end
        if new_id < 0 then
            new_id = 0
        elseif new_id > max_id then
            new_id = max_id
        end
        local prev = state.last_read_id
        if new_id <= prev then
            return { ok = true, marked = 0, last_read_id = prev }
        end
        local marked = 0
        -- LE — обратный диапазон от (dialog, new_id); REQ здесь был бы
        -- reverse equality и вернул бы только точное совпадение id.
        -- После первого сообщения диалога LE уходит в предыдущие
        -- dialog_id — поэтому проверяем префикс и останавливаемся.
        for _, row in messages.index.dialog:pairs({ dialog, new_id },
                { iterator = 'LE' }) do
            if row.dialog_id ~= dialog or row.id <= prev then
                break
            end
            if row.sender_id == peer then
                marked = marked + 1
            end
        end
        read_state:update({ user, dialog }, {
            { '=', 3, new_id },
            { '=', 4, os.time() },
        })
        local outbox_id = nil
        if marked > 0 then
            outbox_id = enqueue_unread(user, dialog, -marked, os.time())
        end
        return { ok = true, marked = marked, last_read_id = new_id,
                 outbox_id = outbox_id }
    end)
end

-- Фактический unread диалога. Без read_state история прочитана (0).
local function dialog_unread(user, peer)
    local dialog = dialog_id(user, peer)
    local state = read_state:get({ user, dialog })
    if state == nil then
        return { ok = true, unread = 0, last_read_id = 0 }
    end
    local unread = 0
    -- REQ по префиксу {dialog} — обратный обход всего диалога (last_read_id
    -- может быть 0, тогда LE от (dialog, 0) не увидел бы ни одного сообщения).
    for _, row in messages.index.dialog:pairs({ dialog },
            { iterator = 'REQ' }) do
        if row.id <= state.last_read_id then
            break
        end
        if row.sender_id == peer then
            unread = unread + 1
        end
    end
    return { ok = true, unread = unread,
             last_read_id = state.last_read_id }
end

-- Все диалоги, в которых пользователь получал сообщения: для сверки и
-- fallback-чтения. O(n) по полученным сообщениям, не hot path.
local function dialog_unread_all(user)
    local entries = {}
    for _, row in messages.index.recipient:pairs({ user }) do
        local dialog = row.dialog_id
        local entry = entries[dialog]
        if entry == nil then
            local state = read_state:get({ user, dialog })
            entry = {
                dialog_id = dialog,
                -- recipient-индекс хранит только полученные строки, поэтому
                -- отправитель здесь всегда собеседник.
                peer_id = row.sender_id,
                unread = 0,
                last_read_id = state and state.last_read_id or 0,
                has_state = state ~= nil,
            }
            entries[dialog] = entry
        end
        -- Без read_state история считается прочитанной, даже если
        -- last_read_id=0: флаг отличает её от реально прочитанного нуля.
        if entry.has_state and row.id > entry.last_read_id then
            entry.unread = entry.unread + 1
        end
    end
    local dialogs = {}
    local total = 0
    for _, entry in pairs(entries) do
        entry.has_state = nil
        total = total + entry.unread
        table.insert(dialogs, entry)
    end
    table.sort(dialogs, function(x, y)
        return x.dialog_id < y.dialog_id
    end)
    return { ok = true, dialogs = dialogs, total = total }
end

local function outbox_row(row)
    return {
        id = row.id,
        event_key = row.event_key,
        payload = row.payload,
        status = row.status,
        attempts = row.attempts,
        next_attempt_at = row.next_attempt_at,
        last_error = row.last_error,
        created_at = row.created_at,
    }
end

local function counter_outbox_pending(limit)
    limit = tonumber(limit) or 50
    if limit <= 0 then
        return {}
    end
    local now = os.time()
    local result = {}
    -- status-индекс отсортирован (status, next_attempt_at); pending идёт
    -- после failed и до sent, поэтому GE+break обходит только pending.
    for _, row in counter_outbox.index.status:pairs({ 'pending' },
            { iterator = 'GE' }) do
        if row.status ~= 'pending' then
            break
        end
        if row.next_attempt_at <= now then
            table.insert(result, outbox_row(row))
            if #result >= limit then
                break
            end
        end
    end
    return result
end

local function counter_outbox_pending_count()
    local count = 0
    for _, row in counter_outbox.index.status:pairs({ 'pending' },
            { iterator = 'GE' }) do
        if row.status ~= 'pending' then
            break
        end
        count = count + 1
    end
    return { count = count }
end

local function counter_outbox_mark(id, status, attempts, next_attempt_at,
                                  last_error)
    if counter_outbox:get({ id }) == nil then
        return { ok = false, error = 'not_found' }
    end
    counter_outbox:update({ id }, {
        { '=', 4, status },
        { '=', 5, attempts },
        { '=', 6, next_attempt_at },
        { '=', 7, last_error or '' },
    })
    return { ok = true, id = id }
end

local function counter_outbox_delete(id)
    return { ok = true, deleted = counter_outbox:delete({ id }) ~= nil }
end

rawset(_G, 'dialog_send', dialog_send)
rawset(_G, 'dialog_list', dialog_list)
rawset(_G, 'dialog_import', dialog_import)
rawset(_G, 'dialog_count', dialog_count)
rawset(_G, 'dialog_has', dialog_has)
rawset(_G, 'dialog_mark_read', dialog_mark_read)
rawset(_G, 'dialog_unread', dialog_unread)
rawset(_G, 'dialog_unread_all', dialog_unread_all)
rawset(_G, 'counter_outbox_pending', counter_outbox_pending)
rawset(_G, 'counter_outbox_pending_count', counter_outbox_pending_count)
rawset(_G, 'counter_outbox_mark', counter_outbox_mark)
rawset(_G, 'counter_outbox_delete', counter_outbox_delete)

local functions = { 'dialog_send', 'dialog_list', 'dialog_import',
                    'dialog_count', 'dialog_has', 'dialog_mark_read',
                    'dialog_unread', 'dialog_unread_all',
                    'counter_outbox_pending', 'counter_outbox_pending_count',
                    'counter_outbox_mark', 'counter_outbox_delete' }
for _, name in ipairs(functions) do
    box.schema.func.create(name, { if_not_exists = true })
end

box.schema.user.create('dialog', { password = 'dialog', if_not_exists = true })
-- Права только на нужный space и процедуры; старые universe-права снимаем,
-- если они остались с предыдущего запуска init.lua.
pcall(box.schema.user.revoke, 'dialog', 'read,write,execute', 'universe')
box.schema.user.grant('dialog', 'read,write', 'space', 'messages',
                      { if_not_exists = true })
box.schema.user.grant('dialog', 'read,write', 'space', 'read_state',
                      { if_not_exists = true })
box.schema.user.grant('dialog', 'read,write', 'space', 'counter_outbox',
                      { if_not_exists = true })
box.schema.user.grant('dialog', 'write', 'sequence', 'message_id',
                      { if_not_exists = true })
box.schema.user.grant('dialog', 'write', 'sequence', 'counter_outbox_id',
                      { if_not_exists = true })
for _, name in ipairs(functions) do
    box.schema.user.grant('dialog', 'execute', 'function', name,
                          { if_not_exists = true })
end
pcall(box.schema.user.revoke, 'guest', 'read,write,execute', 'universe')

print('tarantool: dialog UDF ready')
