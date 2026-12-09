-- TAP-тесты UDF диалогов: работают через net.box с запущенным экземпляром.
-- Запуск внутри контейнера: tarantool /opt/tarantool/dialog_test.lua
local tap = require('tap')
local netbox = require('net.box')

local test = tap.test('dialog UDF')
test:plan(25)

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

local import_rows = {
    { id = base + 1000, sender = a, recipient = b, text = 'imp-1', created_at = os.time() },
    { id = base + 1001, sender = b, recipient = a, text = 'imp-2', created_at = os.time() },
    -- заведомо неверный dialog_id: UDF обязан пересчитать ключ сам
    { id = base + 1002, sender = a, recipient = b, text = 'imp-3', dialog_id = 'broken', created_at = os.time() },
}
table.insert(cleanup_ids, base + 1000)
table.insert(cleanup_ids, base + 1001)
table.insert(cleanup_ids, base + 1002)
local imported = conn:call('dialog_import', { import_rows })
test:ok(imported.ok == true and imported.imported == 3, 'dialog_import вставляет строки')

local found = conn:call('dialog_has', { base + 1002 })
test:ok(found.exists == true, 'dialog_has находит импортированное по каноническому ключу')

conn:call('dialog_import', { import_rows })
local count = conn:call('dialog_count', {})
test:is(count.count, before.count + 6, 'повторный импорт не дублирует строки')

local after_import = conn:call('dialog_send', { a, b, 'после импорта' })
table.insert(cleanup_ids, after_import.id)
test:ok(after_import.id > base + 1002, 'sequence поднят выше импортированных id')

-- После импорта в диалоге 7 сообщений: r1, r2, empty, imp-1..3, after_import.
local full = conn:call('dialog_list', { a, b })
test:is(#full, 7, 'без limit dialog_list отдаёт весь диалог')

-- Пагинация limit/before_id: страницы не пересекаются и не теряют сообщений.
local page1 = conn:call('dialog_list', { a, b, 3 })
test:ok(#page1 == 3 and page1[1].id == after_import.id
        and page1[3].id == base + 1001,
        'первая страница: 3 самых новых сообщения')
local page2 = conn:call('dialog_list', { a, b, 3, page1[3].id })
test:ok(#page2 == 3 and page2[1].id == base + 1000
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

-- Уборка: тестовые строки не должны оставаться в рабочем space.
for _, id in ipairs(cleanup_ids) do
    pcall(function() conn.space.messages:delete({ id }) end)
end

conn:close()
os.exit(test:check() and 0 or 1)
