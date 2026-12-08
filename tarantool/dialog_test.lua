-- TAP-тесты UDF диалогов: работают через net.box с запущенным экземпляром.
-- Запуск внутри контейнера: tarantool /opt/tarantool/dialog_test.lua
local tap = require('tap')
local netbox = require('net.box')

local test = tap.test('dialog UDF')
test:plan(10)

local conn = netbox.connect('127.0.0.1:3301', { user = 'dialog', password = 'dialog' })
test:ok(conn:is_connected(), 'подключение к Tarantool')

-- Уникальные id пары на прогон, чтобы не пересекаться с другими данными.
local base = 1000000 + (os.time() % 1000000) * 2
local a, b = base, base + 1

local before = conn:call('dialog_count', {})
local r1 = conn:call('dialog_send', { a, b, 'первое' })
test:ok(r1.ok == true and type(r1.id) == 'number', 'dialog_send возвращает id')
local r2 = conn:call('dialog_send', { b, a, 'второе' })
test:ok(r2.ok == true and r2.id > r1.id, 'id монотонно растёт')

local list = conn:call('dialog_list', { b, a })
test:is(#list, 2, 'dialog_list отдаёт оба сообщения в обе стороны')
test:is(list[1].from, tostring(a), 'первое сообщение — от a')
test:is(list[1].text, 'первое', 'порядок хронологический')
test:is(list[2].from, tostring(b), 'второе сообщение — от b')

local self_send = conn:call('dialog_send', { a, a, 'себе' })
test:ok(self_send.ok == false and self_send.error == 'self', 'себе — ошибка self')

local empty = conn:call('dialog_send', { a, b, '' })
test:ok(empty.ok == true, 'пустой текст допустим')

local after = conn:call('dialog_count', {})
test:is(after.count - before.count, 3, 'dialog_count учитывает три сообщения')

conn:close()
os.exit(test:check() and 0 or 1)
