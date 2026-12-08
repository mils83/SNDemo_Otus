-- Tarantool: хранилище сообщений диалогов и UDF (ДЗ «Применение In-Memory СУБД»).
-- Python ходит только через процедуры dialog_send/dialog_list/dialog_import/
-- dialog_count; прямых операций со space'ами из приложения нет.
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

box.schema.sequence.create('message_id', { if_not_exists = true })

local function dialog_send(sender, recipient, text)
    if sender == recipient then
        return { ok = false, error = 'self' }
    end
    local id = box.sequence.message_id:next()
    -- created_at фиксируем один раз: то же значение уходит в space и клиенту,
    -- чтобы ответ 201 не разошёлся с сохранённой строкой на границе секунды.
    local created_at = os.time()
    messages:insert({
        id,
        dialog_id(sender, recipient),
        sender,
        recipient,
        text or '',
        created_at,
    })
    return { ok = true, id = id, created_at = created_at }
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

rawset(_G, 'dialog_send', dialog_send)
rawset(_G, 'dialog_list', dialog_list)
rawset(_G, 'dialog_import', dialog_import)
rawset(_G, 'dialog_count', dialog_count)
rawset(_G, 'dialog_has', dialog_has)

local functions = { 'dialog_send', 'dialog_list', 'dialog_import',
                    'dialog_count', 'dialog_has' }
for _, name in ipairs(functions) do
    box.schema.func.create(name, { if_not_exists = true })
end

box.schema.user.create('dialog', { password = 'dialog', if_not_exists = true })
-- Права только на нужный space и процедуры; старые universe-права снимаем,
-- если они остались с предыдущего запуска init.lua.
pcall(box.schema.user.revoke, 'dialog', 'read,write,execute', 'universe')
box.schema.user.grant('dialog', 'read,write', 'space', 'messages',
                      { if_not_exists = true })
box.schema.user.grant('dialog', 'write', 'sequence', 'message_id',
                      { if_not_exists = true })
for _, name in ipairs(functions) do
    box.schema.user.grant('dialog', 'execute', 'function', name,
                          { if_not_exists = true })
end
pcall(box.schema.user.revoke, 'guest', 'read,write,execute', 'universe')

print('tarantool: dialog UDF ready')
