"""Local (subprocess) Procedure Call"""
#
# -*-mode: python; coding: utf-8 -*-
#
# Copyright 2024-2026 Garo AB
# Author: Peter Astrand
#
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.
import os
import time
import socket
import pickle
import struct
import selectors

__all__ = ["LpcServer", "LpcClient", "LpcSelector"]

class LpcBase:
    "Local (subprocess) Procedure Call"
    def __init__(self, sock_fd=False):
        """If sock_fd is True, create a new socketpair. If False,
        use existing from environment. Otherwise, use specified
        file descriptor"""
        self.peer_fd = None
        self.sockets = ()
        self.loop = None
        if sock_fd is False:
            sock_fd_env = os.getenv("NEXTGEN_LPC_SOCK_FD")
            if sock_fd_env:
                self.sock_fd = int(sock_fd_env)
            else:
                # Create a dummy FD
                self.sockets = socket.socketpair()
                self.sock_fd = self.sockets[0].fileno()
        elif sock_fd is True:
            # Keep reference to sockets to avoid destruction
            self.sockets = socket.socketpair()
            self.sock_fd = self.sockets[0].fileno()
            self.peer_fd = self.sockets[1].fileno()
            self.sockets[1].set_inheritable(True)
        else:
            self.sock_fd = sock_fd

        # Data read
        self._r_data = bytearray()
        # Data to write
        self._w_data = bytearray()
        self.future = None
        # Similar to future (which cannot be created in non-async code)
        self.pending_reply = False

    def close(self):
        "Close sockets"
        if self.loop:
            self.loop.remove_reader(self.sock_fd)
        if self.future and not self.future.done():
            self.future.set_exception(RuntimeError("Lpc Closing"))
        for sock in self.sockets:
            try:
                sock.close()
            except OSError:
                pass

    def close_peer(self):
        "Close peer socket. Call this method after subprocess has started."
        assert self.peer_fd
        self.sockets[1].close()

    def get_peer_env(self):
        "Return tuple with environment variable name and value for peer (child)"
        assert self.peer_fd
        return ("NEXTGEN_LPC_SOCK_FD", str(self.peer_fd))

    def read(self):
        "Read once, return message if complete"
        return self._read()

    def _read_cb(self):
        # After add_reader, asyncio will call this method when FD is ready for
        # reading. However, since we allow mixing the sync and async API, it is possible
        # that a read() is called (directly or indirectly via call()) between the asyncio
        # select() and our execution. Thus, it is possible that the FD is no longer
        # readable, so that os.read will block. Two possible solutions:
        # 1) Do select() again on our FD
        # 2) Check if self.future or self.pending_reply - callback read is only needed when awaiting or draining
        # Currently, we are using the latter solution.
        if not (self.future or self.pending_reply):
            return None
        return self._read()

    def _read(self):
        if len(self._r_data) >= 2:
            data_len = 2 + struct.unpack("H", self._r_data[:2])[0]
            remains = data_len - len(self._r_data)
        else:
            data_len = -1
            remains = 2
        try:
            self._r_data.extend(os.read(self.sock_fd, remains))
        except OSError as exc:
            raise RuntimeError(f"Lpc OSError: {exc}") from exc
        if data_len == len(self._r_data):
            msg = self._r_data[2:]
            self._r_data.clear()
            if self.future:
                if not self.future.done():
                    self.future.set_result(msg)
                # Note: await in async_read has its own reference to this future, so it is
                # safe to clear self.future like this
                self.future = None
            self.pending_reply = False
            return msg
        return None

    async def async_read(self):
        "Read and return message"
        import asyncio # pylint: disable=import-outside-toplevel
        self.loop = asyncio.get_running_loop()
        self.future = self.loop.create_future()
        self.loop.add_reader(self.sock_fd, self._read_cb)
        # Shield, so that the future is not cancelled if our caller is. The reply then still resolves it, which
        # clears self.future, and the reply is discarded.
        msg = await asyncio.shield(self.future)
        return msg

    def _prepare_write(self, msg):
        self._w_data = struct.pack("H", len(msg)) + msg

    def write(self):
        "Write once, return True if data remains"
        # Write data using max one write
        try:
            wrote = os.write(self.sock_fd, self._w_data)
        except OSError as exc:
            raise RuntimeError(f"Lpc OSError: {exc}") from exc
        self._w_data = self._w_data[wrote:]
        return bool(self._w_data)

    def selectors_mask(self):
        """Return events that socket should be monitored for.
        To be used with selectors module"""
        if self._w_data:
            return selectors.EVENT_WRITE
        return selectors.EVENT_READ

    def selectors_event(self, mask):
        """Act upon selectors events"""
        if mask & selectors.EVENT_READ:
            self.read()
        if mask & selectors.EVENT_WRITE:
            self.write()

class LpcServer(LpcBase):
    """Lpc server"""
    # Blocking API:
    # serve_forever() / service_once()
    #
    # Non-blocking API:
    # read() if socket is readable
    # write() if socket is writable
    def __init__(self, sock_fd=False):
        super().__init__(sock_fd)
        self.handlers = {}

    def register(self, function, name=None):
        "Register a function that can respond to Lpc requests"
        if name is None:
            name = function.__name__
        self.handlers[name] = function

    def register_attr(self, obj, attr, name=None):
        "Register getattr call for object and attribute"
        if name is None:
            name = attr
        self.handlers[name] = lambda: getattr(obj, attr)

    def register_all(self, obj):
        "Register all public methods and attributes of specified instance"
        for name in dir(obj):
            if name.startswith("_"):
                continue
            attr = getattr(obj, name)
            if hasattr(attr, "__name__"):
                self.register(attr)
            else:
                self.register_attr(obj, name)

    def serve_forever(self):
        "Handle Lpc requests forever"
        while True:
            self.serve_once()

    async def async_serve_forever(self):
        "Handle Lpc requests forever"
        while True:
            await self.async_serve_once()

    def serve_once(self):
        "Handle Lpc requests once (blocking)"
        while not self.read():
            pass
        while self.write():
            pass

    async def async_serve_once(self):
        "Handle Lpc requests once"
        await self.async_read()
        while self.write():
            pass

    def read(self):
        "Read once, handle request and return message if complete"
        if self._w_data:
            # Not taking on new request if earlier response not written
            return None
        msg = super().read()
        if msg is None:
            return None
        try:
            response = self._get_response(msg)
        except Exception as exc: # pylint: disable=W0718
            response = exc
        self._prepare_write(pickle.dumps(response))
        return msg

    async def async_read(self):
        "Read, handle request and return message"
        if self._w_data:
            # Not taking on new request if earlier response not written
            return None
        msg = await super().async_read()
        try:
            response = self._get_response(msg)
            import asyncio # pylint: disable=import-outside-toplevel
            if asyncio.iscoroutine(response):
                response = await response
        except Exception as exc: # pylint: disable=W0718
            response = exc
        self._prepare_write(pickle.dumps(response))
        return msg

    def _get_response(self, msg):
        name, args, kwargs = pickle.loads(msg)
        try:
            return self.handlers[name](*args, **kwargs)
        except KeyError as exc:
            raise RuntimeError(f"LpcServer: No handler for {name}") from exc


class LpcClient(LpcBase):
    """Lpc server proxy (client)"""
    # Note: It is possible to create a LpcServerProxy like xmlrpc does, but for now an
    # explicit call is used.
    def __init__(self, sock_fd=False):
        super().__init__(sock_fd)
        self.msg = None

    # Blocking API:
    # 1. call()
    def call(self, name, *args, **kwargs):
        "Call named server procedure with supplied arguments (blocking)"
        self.call_prepare(name, *args, **kwargs)
        while self.write():
            pass
        return self.response()

    def call_nowait(self, name, *args, **kwargs):
        "Like call(), but do not wait for result"
        self.call_prepare(name, *args, **kwargs)
        while self.write():
            pass
        self.pending_reply = True

    # Non-blocking select() API:
    # 1. call_prepare()
    # 2. write() until False
    # 3. read() until False
    # 4. response()
    def call_prepare(self, name, *args, **kwargs):
        "Prepare call for named server procedure with supplied arguments"
        # This method is used by both sync and async API. When called, it is possible that
        # an earlier async_call or call_nowait has not yet finished. In this case, we need
        # to wait for the earlier call to finish before we can make another one.
        while self.future or self.pending_reply:
            super().read()
        self._prepare_write(pickle.dumps((name, args, kwargs)))

    def read(self):
        "Read once, return True if message is pending"
        self.msg = super().read()
        return self.msg is None

    def response(self):
        "Read and return the response of last call (blocking)"
        while True:
            if self.msg is not None:
                result = pickle.loads(self.msg)
                self.msg = None
                if isinstance(result, Exception):
                    raise result
                return result
            self.read()

    # Asyncio API:
    # 1. await async_call()
    async def async_call(self, name, *args, **kwargs):
        "Call named server procedure with supplied arguments (async)"
        # For now, only read is async, because procedure execution will delay the result
        # (which we read) and it is unlikely that write will block since kernel buffers
        # are quite large
        import asyncio # pylint: disable=import-outside-toplevel
        while self.future:
            # Wait for an earlier call to get its reply. Shield, so that cancelling this call does not cancel it.
            await asyncio.shield(self.future)
        while self.pending_reply:
            await self.async_read()
        self.call_prepare(name, *args, **kwargs)
        while self.write():
            pass
        self.msg = await self.async_read()
        return self.response()


class DummyLpc(LpcServer):
    "Dummy Lpc Server and Client which executes procedures in same process"
    def __init__(self):
        super().__init__(0)

    def call(self, name, *args, **kwargs):
        "Call named server procedure with supplied arguments (blocking)"
        response = self.handlers[name](*args, **kwargs)
        return response

    async def async_call(self, name, *args, **kwargs):
        "Call named server procedure with supplied arguments (async)"
        response = self.handlers[name](*args, **kwargs)
        import asyncio # pylint: disable=import-outside-toplevel
        if asyncio.iscoroutine(response):
            response = await response
        return response

class LpcSelector(selectors.DefaultSelector):
    "Extends selectors.DefaultSelector with sleep method"
    def sleep(self, duration):
        """Sleep for specified duration, handle events in the meantime. register() must have been
        called with data being a tuple of (mask_getter, callback, args...)"""
        timestamp = time.monotonic() + duration
        while True:
            left = timestamp - time.monotonic()
            if left <= 0:
                break
            # Update event mask
            for obj, key in self.get_map().items():
                get_mask = key.data[0]
                if get_mask:
                    self.modify(obj, get_mask(), key.data)
            # callback may also use this sleep method, which means that file objects which
            # were readable or writable are perhaps no longer so. Therefore, we only do
            # one callback per select. To avoid starvation in case a FD is always
            # readable, FD which has been handled is not considered again in the
            # loop. This way, it is safe to call this method recursively; from callbacks
            events = self.select(left)
            while events:
                key, mask = events[0]
                dummy, callback, *args = key.data
                callback(mask, *args)
                self.modify(key.fileobj, 0, key.data)
                events = self.select(0)
