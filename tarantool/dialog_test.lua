-- TAP-тесты UDF диалогов: работают через net.box с запущенным экземпляром.
-- Запуск внутри контейнера: tarantool /opt/tarantool/dialog_test.lua
local tap = require('tap')
local netbox = require('net.box')

local test = tap.test('dialog UDF')
test:plan(14)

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
test:ok(r1.ok == true and type(r1.id) == 'number', 'dialog_send возвращает id')
local r2 = conn:call('dialog_send', { b, a, 'второе' })
table.insert(cleanup_ids, r2.id)
test:ok(r2.ok == true and r2.id > r1.id, 'id монотонно растёт')

local list = conn:call('dialog_list', { b, a })
test:is(#list, 2, 'dialog_list отдаёт оба сообщения в обе стороны')
test:is(list[1].from, tostring(a), 'первое сообщение — от a')
test:is(list[1].text, 'первое', 'порядок хронологический')
test:is(list[2].from, tostring(b), 'второе сообщение — от b')

local reverse = conn:call('dialog_list', { a, b })
test:is(#reverse, 2, 'порядок не зависит от направления вызова')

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

local second_import = conn:call('dialog_import', { import_rows })
local count = conn:call('dialog_count', {})
test:is(count.count, before.count + 6, 'повторный импорт не дублирует строки')

local after_import = conn:call('dialog_send', { a, b, 'после импорта' })
table.insert(cleanup_ids, after_import.id)
test:ok(after_import.id > base + 1002, 'sequence поднят выше импортированных id')

-- Уборка: тестовые строки не должны оставаться в рабочем space.
for _, id in ipairs(cleanup_ids) do
    pcall(function() conn.space.messages:delete({ id }) end)
end

conn:close()
os.exit(test:check() and 0 or 1)
