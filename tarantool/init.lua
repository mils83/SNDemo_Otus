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
    messages:insert({
        id,
        dialog_id(sender, recipient),
        sender,
        recipient,
        text or '',
        os.time(),
    })
    return { ok = true, id = id }
end

local function dialog_list(a, b)
    local result = {}
    for _, row in ipairs(messages.index.dialog:select({ dialog_id(a, b) })) do
        table.insert(result, {
            ['from'] = tostring(row.sender_id),
            to = tostring(row.recipient_id),
            text = row.text,
        })
    end
    return result
end

local function dialog_import(rows)
    local imported = 0
    local max_id = 0
    for _, row in ipairs(rows) do
        messages:replace({
            row.id,
            row.dialog_id or dialog_id(row.sender, row.recipient),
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

rawset(_G, 'dialog_send', dialog_send)
rawset(_G, 'dialog_list', dialog_list)
rawset(_G, 'dialog_import', dialog_import)
rawset(_G, 'dialog_count', dialog_count)

for _, name in ipairs({ 'dialog_send', 'dialog_list', 'dialog_import', 'dialog_count' }) do
    box.schema.func.create(name, { if_not_exists = true })
end

box.schema.user.create('dialog', { password = 'dialog', if_not_exists = true })
box.schema.user.grant('dialog', 'read,write,execute', 'universe', nil,
                      { if_not_exists = true })

print('tarantool: dialog UDF ready')
