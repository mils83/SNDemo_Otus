-- TAP-тесты UDF диалогов: работают через net.box с запущенным экземпляром.
-- Запуск внутри контейнера: tarantool /opt/tarantool/dialog_test.lua
local tap = require('tap')
local netbox = require('net.box')

local test = tap.test('dialog UDF')
test:plan(51)

local conn = netbox.connect('127.0.0.1:3301', { user = 'dialog', password = 'dialog' })
test:ok(conn:is_connected(), 'подключение к Tarantool')

-- Уникальные id на прогон: иначе повтор в ту же секунду ломает ожидания.
math.randomseed(os.time() + math.floor(os.clock() * 1000000))
local base = 1000000000 + (os.time() % 100000000) * 100 + math.random(0, 99)
local a, b = base, base + 1
local cleanup_ids = {}

local before = conn:call('dialog_count', {})
local r1 = conn:call('dialog_send', { a, b, 'первое' })
table.insert(cleanup_ids, r1.id)
test:ok(r1.ok == true and type(r1.id) == 'number'
        and type(r1.created_at) == 'number',
        'dialog_send возвращает id и created_at')
local r2 = conn:call('dialog_send', { b, a, 'второе' })
table.insert(cleanup_ids, r2.id)
test:ok(r2.ok == true and r2.id > r1.id, 'id монотонно растёт')

local list = conn:call('dialog_list', { b, a })
test:is(#list, 2, 'dialog_list отдаёт оба сообщения в обе стороны')
-- Курсорная пагинация ходит от новых к старым, поэтому и полный список тоже.
test:is(list[1].id, r2.id, 'newest-first: первым идёт последнее сообщение')
test:is(list[1].from, tostring(b), 'newest-first: сверху сообщение от b')
test:is(list[1].text, 'второе', 'порядок от новых к старым')
test:is(list[2].from, tostring(a), 'дальше — сообщение от a')
test:is(list[2].text, 'первое', 'самое старое сообщение — последним')
test:ok(type(list[1].created_at) == 'number'
        and type(list[2].created_at) == 'number',
        'dialog_list отдаёт created_at')

local reverse = conn:call('dialog_list', { a, b })
test:ok(#reverse == 2 and reverse[1].id == r2.id,
        'порядок не зависит от направления вызова')

local self_send = conn:call('dialog_send', { a, a, 'себе' })
test:ok(self_send.ok == false and self_send.error == 'self', 'себе — ошибка self')

local empty = conn:call('dialog_send', { a, b, '' })
table.insert(cleanup_ids, empty.id)
test:ok(empty.ok == true, 'пустой текст допустим')

-- Импортные id обязаны быть выше текущего sequence. base — time-derived и
-- на пересозданном стенде (или после wrap os.time() % 100000000) может
-- оказаться ниже уже израсходованных id: тогда base+1000.. станут старше
-- r1 и сломают порядок сообщений, хотя UDF работает верно. Probe-send даёт
-- фактический current sequence, от него и отсчитываем import id.
local probe_a, probe_b = base + 8, base + 9
local probe_dialog = probe_a .. ':' .. probe_b
local probe = conn:call('dialog_send', { probe_a, probe_b, 'probe' })
table.insert(cleanup_ids, probe.id)
local import_id1 = probe.id + 1000
local import_id2 = probe.id + 1001
local import_id3 = probe.id + 1002

local import_rows = {
    { id = import_id1, sender = a, recipient = b, text = 'imp-1', created_at = os.time() },
    { id = import_id2, sender = b, recipient = a, text = 'imp-2', created_at = os.time() },
    -- заведомо неверный dialog_id: UDF обязан пересчитать ключ сам
    { id = import_id3, sender = a, recipient = b, text = 'imp-3', dialog_id = 'broken', created_at = os.time() },
}
table.insert(cleanup_ids, import_id1)
table.insert(cleanup_ids, import_id2)
table.insert(cleanup_ids, import_id3)
local imported = conn:call('dialog_import', { import_rows })
test:ok(imported.ok == true and imported.imported == 3, 'dialog_import вставляет строки')

local found = conn:call('dialog_has', { import_id3 })
test:ok(found.exists == true, 'dialog_has находит импортированное по каноническому ключу')

conn:call('dialog_import', { import_rows })
local count = conn:call('dialog_count', {})
-- +7: r1, r2, empty, probe и три импортированные строки.
test:is(count.count, before.count + 7, 'повторный импорт не дублирует строки')

local after_import = conn:call('dialog_send', { a, b, 'после импорта' })
table.insert(cleanup_ids, after_import.id)
test:ok(after_import.id > import_id3, 'sequence поднят выше импортированных id')

-- После импорта в диалоге 7 сообщений: r1, r2, empty, imp-1..3, after_import.
local full = conn:call('dialog_list', { a, b })
test:is(#full, 7, 'без limit dialog_list отдаёт весь диалог')

-- Пагинация limit/before_id: страницы не пересекаются и не теряют сообщений.
local page1 = conn:call('dialog_list', { a, b, 3 })
test:ok(#page1 == 3 and page1[1].id == after_import.id
        and page1[3].id == import_id2,
        'первая страница: 3 самых новых сообщения')
local page2 = conn:call('dialog_list', { a, b, 3, page1[3].id })
test:ok(#page2 == 3 and page2[1].id == import_id1
        and page2[3].id == r2.id,
        'вторая страница продолжает с before_id, без дублей')

local paged = {}
for _, page in ipairs({ page1, page2 }) do
    for _, row in ipairs(page) do
        table.insert(paged, row.id)
    end
end
local page3 = conn:call('dialog_list', { a, b, 3, page2[3].id })
for _, row in ipairs(page3) do
    table.insert(paged, row.id)
end
local same = #paged == #full
for i, row in ipairs(full) do
    if paged[i] ~= row.id then
        same = false
    end
end
test:ok(same, 'страницы без дублей и потерь, newest-first')

test:ok(#page3 == 1 and page3[1].id == r1.id,
        'последняя страница — граница диалога (один остаток)')

local tail = conn:call('dialog_list', { a, b, 3, page3[1].id })
test:is(#tail, 0, 'before_id самого старого сообщения — пустой хвост')

-- limit ровно в размер диалога не должен ничего добирать из соседних диалогов.
local exact = conn:call('dialog_list', { a, b, 7 })
test:is(#exact, 7, 'limit == размер диалога отдаёт ровно все сообщения')

local c, d = base + 2, base + 3
local other = conn:call('dialog_send', { c, d, 'другой диалог' })
table.insert(cleanup_ids, other.id)
local other_list = conn:call('dialog_list', { c, d })
local ab_list = conn:call('dialog_list', { a, b })
test:ok(#other_list == 1 and other_list[1].id == other.id and #ab_list == 7,
        'частичный ключ не захватывает чужие диалоги')

-- --- read_state и counter_outbox -----------------------------------------

local json = require('json')
local outbox = conn.space.counter_outbox
local read_state = conn.space.read_state
local dialog_ab = a .. ':' .. b
local dialog_cd = c .. ':' .. d

-- dialog_send создаёт read_state получателя и outbox с +1.
test:ok(type(r1.outbox_id) == 'number' and r1.outbox_id > 0,
        'dialog_send возвращает outbox_id')
local send_row = outbox:get({ r1.outbox_id })
test:ok(send_row ~= nil and send_row.status == 'pending'
        and send_row.attempts == 0 and send_row.next_attempt_at == 0,
        'outbox send: pending, attempts=0, next_attempt_at=0')
local send_payload = json.decode(send_row.payload)
test:ok(#send_payload.operations == 2
        and send_payload.operations[1].namespace == 'unread'
        and send_payload.operations[1].key == tostring(b) .. ':' .. dialog_ab
        and send_payload.operations[1].delta == 1
        and send_payload.operations[2].namespace == 'unread'
        and send_payload.operations[2].key == tostring(b) .. ':total'
        and send_payload.operations[2].delta == 1,
        'payload send: +1 для диалога и total')
test:ok(send_payload.idempotency_key == send_row.event_key
        and #send_row.event_key > 0,
        'idempotency_key совпадает с event_key')

-- unread и unread_all: b получил 5 сообщений от a, a — 2 от b.
test:is(conn:call('dialog_unread', { b, a }).unread, 5,
        'dialog_unread считает сообщения собеседника после baseline')
test:is(conn:call('dialog_unread', { b, base + 999 }).unread, 0,
        'dialog_unread без read_state — 0')

local unread_all_a = conn:call('dialog_unread_all', { a })
local ab_entry = nil
for _, entry in ipairs(unread_all_a.dialogs) do
    if entry.dialog_id == dialog_ab then
        ab_entry = entry
    end
end
test:ok(ab_entry ~= nil and ab_entry.peer_id == b and ab_entry.unread == 2
        and ab_entry.last_read_id == r1.id,
        'dialog_unread_all: диалог, peer, unread, last_read_id')
test:is(unread_all_a.total, 2, 'dialog_unread_all: total')

-- mark_read: k только по сообщениям собеседника в диапазоне (prev, new].
local marked1 = conn:call('dialog_mark_read', { b, a, r1.id })
test:ok(marked1.ok == true and marked1.marked == 1
        and marked1.last_read_id == r1.id
        and type(marked1.outbox_id) == 'number' and marked1.outbox_id > 0,
        'dialog_mark_read: marked=k и outbox_id')
local read_payload = json.decode(outbox:get({ marked1.outbox_id }).payload)
test:ok(#read_payload.operations == 2
        and read_payload.operations[1].key == tostring(b) .. ':' .. dialog_ab
        and read_payload.operations[1].delta == -1
        and read_payload.operations[2].key == tostring(b) .. ':total'
        and read_payload.operations[2].delta == -1,
        'payload read: -k для диалога и total')
test:is(conn:call('dialog_unread', { b, a }).unread, 4,
        'после mark_read unread уменьшился на k')
local marked_same = conn:call('dialog_mark_read', { b, a, r1.id })
test:ok(marked_same.ok == true and marked_same.marked == 0
        and marked_same.outbox_id == nil,
        'повторный mark_read: marked=0 без outbox')
local marked_all = conn:call('dialog_mark_read', { b, a })
test:ok(marked_all.ok == true and marked_all.marked == 4
        and marked_all.last_read_id == after_import.id,
        'mark_read без id: весь диалог, marked=4')
test:is(conn:call('dialog_unread', { b, a }).unread, 0,
        'после отметки всего unread=0')
local foreign = conn:call('dialog_mark_read', { b, a, other.id })
test:ok(foreign.ok == false and foreign.error == 'not_in_dialog',
        'mark_read чужого id — not_in_dialog')

-- История (dialog_import) считается прочитанной; unread даёт только новое.
local e, f = base + 4, base + 5
local dialog_ef = e .. ':' .. f
conn:call('dialog_import', { {
    { id = base + 2000, sender = e, recipient = f, text = 'hist-1', created_at = os.time() },
    { id = base + 2001, sender = f, recipient = e, text = 'hist-2', created_at = os.time() },
} })
table.insert(cleanup_ids, base + 2000)
table.insert(cleanup_ids, base + 2001)
test:is(conn:call('dialog_unread', { f, e }).unread, 0,
        'история без read_state считается прочитанной')
local fresh = conn:call('dialog_send', { e, f, 'новое' })
table.insert(cleanup_ids, fresh.id)
test:is(conn:call('dialog_unread', { f, e }).unread, 1,
        'первое новое сообщение: unread=1')
test:is(conn:call('dialog_unread', { e, f }).unread, 0,
        'у отправителя нет read_state — unread=0')
local reply = conn:call('dialog_send', { f, e, 'ответ' })
table.insert(cleanup_ids, reply.id)
test:is(conn:call('dialog_unread', { e, f }).unread, 1,
        'baseline получателя до вставки: история не всплывает')

-- mark_read без read_state: baseline = max, marked=0, история не становится unread.
local g, h = base + 6, base + 7
local dialog_gh = g .. ':' .. h
conn:call('dialog_import', { {
    { id = base + 2002, sender = h, recipient = g, text = 'old', created_at = os.time() },
} })
table.insert(cleanup_ids, base + 2002)
local no_state = conn:call('dialog_mark_read', { g, h })
test:ok(no_state.ok == true and no_state.marked == 0
        and no_state.last_read_id == base + 2002
        and no_state.outbox_id == nil,
        'mark_read без read_state: baseline=max, marked=0')
test:is(conn:call('dialog_unread', { g, h }).unread, 0,
        'mark_read без read_state не поднимает историю')

-- Outbox: pending -> mark sent -> delete.
local function pending_has(id)
    for _, row in ipairs(conn:call('counter_outbox_pending', { 10000 })) do
        if row.id == id then
            return true
        end
    end
    return false
end

test:ok(pending_has(other.outbox_id), 'counter_outbox_pending отдаёт pending')
local pending_before = conn:call('counter_outbox_pending_count', {}).count
local mark_res = conn:call('counter_outbox_mark',
        { other.outbox_id, 'sent', 1, 0, '' })
test:ok(mark_res.ok == true
        and outbox:get({ other.outbox_id }).status == 'sent',
        'counter_outbox_mark меняет статус')
test:is(conn:call('counter_outbox_pending_count', {}).count,
        pending_before - 1, 'sent больше не pending (count)')
test:ok(not pending_has(other.outbox_id),
        'counter_outbox_pending не отдаёт sent')
local del_res = conn:call('counter_outbox_delete', { other.outbox_id })
test:ok(del_res.ok == true and outbox:get({ other.outbox_id }) == nil,
        'counter_outbox_delete удаляет строку')

-- Уборка: тестовые строки не должны оставаться в рабочем space.
local cleanup_outbox = {
    r1.outbox_id, r2.outbox_id, empty.outbox_id, probe.outbox_id,
    after_import.outbox_id, other.outbox_id, fresh.outbox_id,
    reply.outbox_id, marked1.outbox_id, marked_all.outbox_id,
}
for _, id in ipairs(cleanup_outbox) do
    pcall(function() conn:call('counter_outbox_delete', { id }) end)
end
for _, pair in ipairs({
    { b, dialog_ab }, { a, dialog_ab }, { d, dialog_cd },
    { probe_b, probe_dialog },
    { f, dialog_ef }, { e, dialog_ef }, { g, dialog_gh },
}) do
    pcall(function() read_state:delete({ pair[1], pair[2] }) end)
end
for _, id in ipairs(cleanup_ids) do
    pcall(function() conn.space.messages:delete({ id }) end)
end

conn:close()
os.exit(test:check() and 0 or 1)
