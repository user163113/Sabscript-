local EventBus = {} EventBus.__index = EventBus

local function new() local self = setmetatable({ _listeners = {}, _nextListenerId = 1, _timers = {}, _nextTimerId = 1, _errorHandler = function(err) print("EventBus error:", err) end, }, EventBus) return self end

local function insert_listener(list, listener) local inserted = false for i = 1, #list do if listener.priority > list[i].priority then table.insert(list, i, listener) inserted = true break end end if not inserted then table.insert(list, listener) end end

function EventBus:on(event, fn, opts) opts = opts or {} assert(type(event) == "string" and type(fn) == "function", "bad args") local list = self._listeners[event] or {} local id = self._nextListenerId self._nextListenerId = id + 1 local listener = { id = id, fn = fn, priority = opts.priority or 0, once = opts.once and true or false, active = true, } insert_listener(list, listener) self._listeners[event] = list return id end

function EventBus:once(event, fn, opts) opts = opts or {} opts.once = true return self:on(event, fn, opts) end

function EventBus:off(event, id_or_fn) if event == nil then if id_or_fn == nil then self._listeners = {} return end for k, list in pairs(self._listeners) do for i = #list, 1, -1 do local l = list[i] if l.id == id_or_fn or l.fn == id_or_fn then table.remove(list, i) end end if #list == 0 then self._listeners[k] = nil end end return end

local list = self._listeners[event] if not list then return end if id_or_fn == nil then self._listeners[event] = nil return end for i = #list, 1, -1 do local l = list[i] if l.id == id_or_fn or l.fn == id_or_fn then table.remove(list, i) end end if #list == 0 then self._listeners[event] = nil end end

function EventBus:setActive(event, id, active) local list = self._listeners[event] if not list then return false end for _, l in ipairs(list) do if l.id == id then l.active = not not active return true end end return false end

local function safeCall(handler, ...) local ok, res = xpcall(handler, debug.traceback, ...) if not ok then return false, res end return true, res end

function EventBus:emit(event, ...) local list = self._listeners[event] if not list then return end local snapshot = {} for i = 1, #list do snapshot[i] = list[i] end

for _, l in ipairs(snapshot) do if l.active then local ok, err = safeCall(l.fn, ...) if not ok then safeCall(self._errorHandler, err) end if l.once then self:off(event, l.id) end end end end

function EventBus:emitAsync(event, ...) local list = self._listeners[event] if not list then return end local snapshot = {} for i = 1, #list do snapshot[i] = list[i] end

for _, l in ipairs(snapshot) do if l.active then local co = coroutine.create(function(...) local ok, err = safeCall(l.fn, ...) if not ok then safeCall(self._errorHandler, err) end end) local success, err = coroutine.resume(co, ...) if not success then safeCall(self._errorHandler, err) end if l.once then self:off(event, l.id) end end end end

function EventBus:schedule(delay, event, ...) assert(type(delay) == "number" and delay >= 0, "bad delay") assert(type(event) == "string", "bad event") local id = self._nextTimerId self._nextTimerId = id + 1 local t = { id = id, time = delay, event = event, args = {...} } table.insert(self._timers, t) return id end

function EventBus:cancelTimer(id) for i = #self._timers, 1, -1 do if self._timers[i].id == id then table.remove(self._timers, i) return true end end return false end

function EventBus:update(dt) if dt <= 0 then return end for i = #self._timers, 1, -1 do local t = self._timers[i] t.time = t.time - dt if t.time <= 0 then table.remove(self._timers, i) local ok, err = xpcall(function() self:emit(t.event, table.unpack(t.args)) end, debug.traceback) if not ok then safeCall(self._errorHandler, err) end end end end

function EventBus:setErrorHandler(fn) if type(fn) == "function" then self._errorHandler = fn end end

local defaultBus = new()

local M = { new = new, default = defaultBus, on = function(...) return defaultBus:on(...) end, once = function(...) return defaultBus:once(...) end, off = function(...) return defaultBus:off(...) end, emit = function(...) return defaultBus:emit(...) end, emitAsync = function(...) return defaultBus:emitAsync(...) end, schedule = function(...) return defaultBus:schedule(...) end, cancelTimer = function(...) return defaultBus:cancelTimer(...) end, update = function(...) return defaultBus:update(...) end, setErrorHandler = function(...) return defaultBus:setErrorHandler(...) end, setActive = function(...) return defaultBus:setActive(...) end, }

return M
