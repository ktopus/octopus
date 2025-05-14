--
-- LUA-интерфейс для выполнения iproto-запросов
--

--
-- Подключаем дополнительные модули
--
local ffi = require ("ffi")
local tbf = require ("tbuf")
local ilb = require ("iproto.lib")
local net = require ("net")

--
-- Импортируем глобальные определения локально
--
local type     = type
local assert   = assert
local tonumber = tonumber

--
-- Определяем модуль в новом и старом стиле
--
local iproto = {}
module (...)

--
-- C-определения дескрипторов iproto-соединения с сервером и синхронизатора
-- для отправки запросов/получения ответоа
--
-- Определение дескрипторов и функций должны полностью совпадать с определениями
-- в файлах iproto.h и iproto_lua.h
--
-- Определения iproto_future_list и iproto_mbox берутся из mbox.h после его
-- обработки командой cpp -I.. -I. iproto.h, запущенной из каталога include
-- (так как ffi не понимает макросов)
--
-- Функции для работы с TCP-сервером доступны не через ffi, а через LUA-api и
-- импортируются как модуль socket.lib. Такой вариант необходим, так как нужно
-- регистрировать и вызывать LUA-функции из C-кода
--
ffi.cdef [[
	struct iproto;
	struct iproto_mbox;
	struct luaO_iproto_mbox
	{
		struct iproto_mbox* mbox;
	};

	void luaO_iproto_mbox_init (struct luaO_iproto_mbox* _mbox);
	int luaO_iproto_mbox_sent (struct luaO_iproto_mbox* _mbox);
	int luaO_iproto_mbox_count (struct luaO_iproto_mbox* _mbox);
	struct iproto* luaO_iproto_mbox_peek (struct luaO_iproto_mbox* _mbox);
	struct iproto* luaO_iproto_mbox_get (struct luaO_iproto_mbox* _mbox);
	void luaO_iproto_mbox_reset (struct luaO_iproto_mbox* _mbox);
	void luaO_iproto_mbox_release (struct luaO_iproto_mbox* _mbox);

	struct net_egress_iproto;
	struct luaO_iproto_egress
	{
		struct net_egress_iproto* peer;
	};

	void luaO_iproto_egress_init (struct luaO_iproto_egress* _e);
	void luaO_iproto_egress_connect (struct luaO_iproto_egress* _e, const char* _addr);
	const char* luaO_iproto_egress_peername (struct luaO_iproto_egress* _e);
	uint32_t luaO_iproto_egress_send_mbox (struct luaO_iproto_egress* _e, struct luaO_iproto_mbox* _mbox,
										   u16 _msg, u16 _sid, void* _data, int _len);
	void luaO_iproto_egress_close (struct luaO_iproto_egress* _e);
	void luaO_iproto_egress_release (struct luaO_iproto_egress* _e);

	struct net_service_iproto;
	struct luaO_iproto_service
	{
		struct net_service_iproto* service;
	};

	void luaO_iproto_service_init (struct luaO_iproto_service* _s);
	void luaO_iproto_service_bind (struct luaO_iproto_service* _s, const char* _addr, int _wlimit);
	void luaO_iproto_service_clear (struct luaO_iproto_service* _s);
	void luaO_iproto_service_stop (struct luaO_iproto_service* _s);
	void luaO_iproto_service_release (struct luaO_iproto_service* _s);
]]

--
-- Сами типы объявлены в автогенерируемом файле cdef.lua
--
-- Для ffi.sizeof используем iproto*_0 типы, у которых обрезано объявление
-- поля data. Если использовать тип с data[?] (iproto или iproto_retcode,
-- то ffi.sizeof не сможет определить размер такого типа). Для указателей
-- же используем объявление типа с полем data[?], чтобы можно было получать
-- доступ к данным запроса
--
local iproto_t             = ffi.typeof ('struct iproto_0')
local iproto_ptr_t         = ffi.typeof ('struct iproto*')
local iproto_retcode_t     = ffi.typeof ('struct iproto_retcode_0')
local iproto_retcode_ptr_t = ffi.typeof ('struct iproto_retcode*')
--
-- Отдельно для использования с ffi.new объявляем тип с полем data[?] чтобы
-- можно было задать размер поля данных
--
local iproto_msg_t = ffi.typeof ('struct iproto')

--
-- Типы данных, доступные снаружи пакета
--
iproto.ptr_t         = iproto_ptr_t
iproto.retcode_ptr_t = iproto_retcode_ptr_t

--
-- Методы коллектора ответов на iproto-запросы
--
-- Объекты этого класса предназначены для организации параллельной работы
-- с одним или несколькими соединениями
--
-- Получаемые ответы будут сохраняться в пуле памяти нити, в которой объявлен
-- mbox. Поэтому нужно учитывать, что ответы должны быть обработаны до очистки
-- памяти нити
--
local luaO_iproto_mbox_op = {
	--
	-- Инициализация коллектора сообщений
	--
	init = ffi.C.luaO_iproto_mbox_init,

	--
	-- Подождать прихода заданного количества ответов в течении заданного
	-- времени
	--
	-- Если в качестве _count задано число меньше или равное нулю, то будет
	-- ожидаться приход ответов на сообщения, которые были отправлены с помощью
	-- send с момента создания iproto_mbox или последнего reset
	--
	-- Возвращает: 1 - если было получено заданное количество сообщений,
	--             0 - если ожидание завершилось по таймауту,
	--            -1 - если ожидание было прервано.
	--
	-- _timeout == 0 означает условно бесконечное ожидание. Условно потому, что
	-- ожидание все равно будет конечно, но будет регулироваться внутренними
	-- таймаутами. При таком ожидании гарантируется, что на все запросы будут
	-- получены ответы, но некоторые ответы могут быть сгенерированы автоматически
	-- с сообщениями об ошибке ожидания
	--
	wait = ilb.iproto_mbox_wait,

	--
	-- Количество отправленных запросов от момента создания коллектора или
	-- вызова mbox:reset (). Данный счётчик уменьшается по мере выбирания
	-- полученных ответов с помощью метода get.
	--
	sent = ffi.C.luaO_iproto_mbox_sent,

	--
	-- Число принятых ответов
	--
	count = ffi.C.luaO_iproto_mbox_count,

	--
	-- Получить первый iproto-ответ
	--
	-- Сообщение НЕ будет удалено из коллектора. nil может быть возвращён
	-- только в случае, если больше ответов не осталось (count () == 0)
	--
	peek = ffi.C.luaO_iproto_mbox_peek,

	--
	-- Извлечь первый iproto-ответ
	--
	-- Ответ будет удален из коллектора и будет уменьшен счётчик отправленных
	-- сообщений (sent). nil может быть возвращён только в случае, если больше
	-- ответов не осталось (count () == 0), при этом sent () будет показывать
	-- количество отправленных сообщений, на которые ещё не получены ответы
	--
	get = ffi.C.luaO_iproto_mbox_get,

	--
	-- Полностью зачистить синхронизатор от сообщений и ответов
	--
	reset = ffi.C.luaO_iproto_mbox_reset
}

--
-- Определяем тип данных для работы со списком сокетов
--
local luaO_iproto_mbox_t = ffi.metatype (ffi.typeof ('struct luaO_iproto_mbox'),
							{
								__index = luaO_iproto_mbox_op,
								__gc    = ffi.C.luaO_iproto_mbox_release
							})

--
-- Создать синхронизатор
--
function iproto.mbox ()
	local s = luaO_iproto_mbox_t ()
	s:init ()
	return s
end

--
-- Методы управления iproto-соединением
--
local luaO_iproto_egress_op = {
	--
	-- Начальная инициализация соединения
	--
	init = ffi.C.luaO_iproto_egress_init,

	--
	-- Установить iproto-соединение с заданным адресом
	--
	-- Если соединение уже установлено, то оно будет предварительно закрыто
	--
	-- Соединение выполняется в фоне пока не будет установлено. Если соединение
	-- было разорвано, то будут опять выполняться попытки переустановки пока
	-- соединение не будет закрыто. Для одного и того же адреса открывается
	-- только одно соединение, все остальные будут его разделять. Соединение
	-- будет закрыто только когда будет удалена последняя ссылка на него
	--
	-- Для выполнения шардированных iproto-запросов внутрь кластера определены
	-- два псевдо-адреса: __primary.local и __secondary.local. При их задании
	-- в качестве адреса соединения выполняется полноценное локальное iproto-соединение
	-- с соответствующим primary или secondary адресом, на котором данный инстанс
	-- принимает шардированные iproto-запросы. Таким образом обмен данными будет
	-- выполняться через сетевую подсистему операционной системы, на которой
	-- работает данный инстанс octopus. С одной стороны это не очень оптимально
	-- по скорости работы, зато очень просто и безопасно, так как LUA оказывается
	-- полностью отделён от внутренней кухни обработки iproto-запросов и
	-- взаимодействует с другими подсистемами octopus только через стандартную
	-- и безопасную прослойку операционной системы. Дополнительным бонусом
	-- является отличная параллелизация выполнения программы без дополнительных
	-- усилий со стороны LUA-разработчика. При этом LUA получает весь набор
	-- стандартных возможностей: локальную обработку запросов или проксирование
	-- в зависимости от кода запроса и местоположения шарда/лидера, ожидание
	-- при смене лидера, сообщения об ошибках, эффективную упаковку результата
	-- обработки запроса в непрерывный буфер и прочее
	--
	-- NOTE: реализация взаимодействия LUA с octopus для выполнения шардированных
	--       iproto-запросов напрямую без использования сетевой подсистемы требует
	--       значительных переделок в коде octopus, так как необходимо реализовать
	--       отдельный класс-обработчик взаимодействия с внутренними клиентами
	--       (параллельно с iproto_ingress_svc) со всем необходимым обвесом. Со
	--       стороны клиента так же придётся делать специальную поддержку событий
	--       появления данных, которые уже нельзя будет повесить на ev_io. В общем
	--       геморроя много, а будет ли от всего этого реальный профит не совсем
	--       понятно (так как скорость обмена данными через loopback-интерфейс и
	--       так весьма велика)
	--
	connect = ffi.C.luaO_iproto_egress_connect,

	--
	-- Читабельное имя для соединения
	--
	name = function (_self)
		return ffi.string (ffi.C.luaO_iproto_egress_peername (_self))
	end,

	--
	-- Отправить запрос в заданное iproto-соединение с ожиданием ответа на
	-- заданном коллекторе сообщений
	--
	-- На одном коллекторе можно ожидать ответы, отправленные через разные
	-- соединения
	--
	-- Данная функция не блокируется и только помещает сообщение в буфер вывода.
	-- Реальная отправка будет выполнена позже. Присоединяемые данные будут
	-- скопированы в пул памяти буфера вывода
	--
	send_mbox = ffi.C.luaO_iproto_egress_send_mbox,

	--
	-- Отправка iproto-сообщения с ожиданием ответа
	--
	send = function (_self, _msg, _sid, _data, _len)
		local v = ilb.iproto_egress_send (_self, _msg, _sid, _data, _len)
		if v ~= nil then
			v = ffi.cast (iproto_ptr_t, v)
		end
		return v
	end,

	--
	-- Закрыть соединение
	--
	-- Вызов данного метода не сделает данную переменную невалидной,
	-- но закроет соединение и запустит процедуру автоматического
	-- пересоединения
	--
	close = ffi.C.luaO_iproto_egress_close
}

--
-- Определяем тип данных для работы с iproto-соединением
--
local luaO_iproto_egress_t = ffi.metatype (ffi.typeof ('struct luaO_iproto_egress'),
						{
							__index = luaO_iproto_egress_op,
							__gc = ffi.C.luaO_iproto_egress_release
						})

--
-- Выполнить iproto-соединение с заданным адресом
--
-- Соединение выполняется асинхронно
--
function iproto.connect (_addr)
	local s = luaO_iproto_egress_t ()
	s:init ()
	s:connect (_addr)
	return s
end

--
-- Методы управления iproto-сервисом
--
local luaO_iproto_service_op = {
	--
	-- Начальная инициализация переменной
	--
	init = ffi.C.luaO_iproto_service_init,

	--
	-- Запустить iproto-сервис на аданном адресе с заданным ограничением
	-- по обработчикам
	--
	bind = ffi.C.luaO_iproto_service_bind,

	--
	-- Полностью очистить таблицу обработчиков и установить обработчик
	-- команды PING по умолчанию
	--
	clear = ffi.C.luaO_iproto_service_clear,

	--
	-- Регистрация обработчика
	--
	-- @param[in] _self переменная типа luaO_iproto_service_t
	-- @param[in] _msg_code код команды (или -1, если задаётся обработчик дла
	--                      тех команд, которые не имеют явно заданного обработчика)
	-- @param[in] _function обработчик команды
	-- @param[in] _flags (опционально или 0, если регистрируется обработчик,
	--                    который может блокироваться или 1 если регистрируется
	--                    обработчик, который не должен блокироваться)
	--
	-- _function принимает два параметра:
	--     _wbuf типа указатель на net_buf из модуля net.lua
	--     _msg  типа iproto_ptr_t (указатель на iproto-сообщение)
	--
	register = ilb.iproto_service_register,

	--
	-- Остановить работу сервиса и освободить порт
	--
	-- После данной операции сервис может быть только удалён.
	--
	stop = ffi.C.luaO_iproto_service_stop
}

--
-- Враппер для вызова пользовательского обработчика
--
-- По сути нужен только для правильного преобразования типов указателей
-- передаваемых в функцию, чтобы не возиться с этим в каждом обработчике
--
function __service_callback__ (_callback, _wbuf, _msg)
	_callback (net.netmsg_ptr_t (_wbuf), iproto.ptr_t (_msg))
end

--
-- Определяем тип данных для работы с iproto-сервисом
--
local luaO_iproto_service_t = ffi.metatype (ffi.typeof ('struct luaO_iproto_service'),
						{
							__index = luaO_iproto_service_op,
							__gc = ffi.C.luaO_iproto_service_release
						})

--
-- Запустить iproto-сервис на заданном адресе с заданным лимитом на
-- исполнителей
--
function iproto.service (_addr, _wlimit)
	local s = luaO_iproto_service_t ()
	s:init ()
	s:bind (_addr, _wlimit)
	return s
end

--
-- Преобразование sync, который возвращает mbox:send и который задаётся
-- в полях iproto.sync в ключ для использования в таблицах
--
-- Когда строим пакет запросов в виде ассоциативной таблицы для связывания
-- ответа с исходным запросом необходимо использовать в качестве ключа
-- возвращаемое send значение (для поиска исходного запроса по значению
-- reply.sync). Непосредственно использовать результат send и значение
-- поля reply.sync нельзя, так как LUA работает с таблицами, индексированными
-- числами не как с ассоциативными, а пытается эмулировать обычный массив.
-- Это приводит к тому, что при удалении элементов из такого массива исходная
-- связь ответа с запросом теряется. Как заставить LUA использовать не массив
-- а ассоциации для такого варианта я пока не нашёл, поэтому приходится
-- преобразовывать number в бинарную строку и обратно. В этом случае LUA
-- корректно работает с таблицей как с ассоциативным массивом
--
-- FIXME: поскольку это вариант с постоянным распределением памяти, то он
--        крайне неэффективен. Нужно искать какое-то другое решение, но
--        пока так. Может сделать собственный тип хэш u32 на void*?
--
iproto.key = ilb.iproto_key

--
-- Обратное преобразование
--
iproto.sync = ilb.iproto_sync

--
-- Полный размер iproto-сообщения
--
-- Вызывающия функция должна гарантировать, что память заголовка сообщения
-- валидна
--
function iproto.size (_msg)
	local msg = iproto_ptr_t (_msg)
	return ffi.sizeof (iproto_t) + msg.data_len
end

--
-- Проверить наличие в буфере (tbuf) полного iproto-сообщения без удаления
-- его из буфера
--
function iproto.peek (_buf)
	assert (_buf)

	if _buf:len () < ffi.sizeof (iproto_t) then
		return nil
	end

	if _buf:len () < iproto.size (_buf.ptr) then
		return nil
	end

	return ffi.cast (iproto_ptr_t, _buf.ptr)
end

--
-- Аналогичная функция для проверки полного iproto-ответа
--
function iproto.peek_retcode (_buf)
	assert (_buf)

	if _buf:len () < ffi.sizeof (iproto_retcode_t) then
		return nil
	end

	if _buf:len () < iproto.size (_buf.ptr) then
		return nil
	end

	return ffi.cast (iproto_retcode_ptr_t, _buf.ptr)
end

--
-- Прочитать полный iproto-запрос из буфера
--
function iproto.read (_buf)
	assert (_buf)

	msg = iproto.peek (_buf)
	if msg then
		_buf:skip (iproto.size (msg))
	end
	return msg
end

--
-- Аналогичная функция для чтения iproto-ответа
--
function iproto.read_retcode (_buf)
	assert (_buf)

	msg = iproto.peek_retcode (_buf)
	if msg then
		_buf:skip (iproto.size (msg))
	end
	return msg
end

--
-- Создать копию iproto-сообщения в памяти под управлением сборщика
-- мусора LUA
--
-- Если я правильно понял, то здесь можно применить ffi.sizeof к созданному
-- сообщению, так как здесь LUA уже знает размер этого блока (после подстановки
-- _msg.data_len в поле data[?]), но не к исходному указателю _msg, так как
-- там LUA ничего о размере памяти не знает
--
function iproto.copy (_msg)
	assert (_msg)

	local msg = ffi.new (iproto_msg_t, _msg.data_len)
	ffi.copy (msg, _msg, ffi.sizeof (msg))
	return msg
end

--
-- Возвращаем функции модуля
--
return iproto
