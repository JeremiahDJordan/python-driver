# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

AsyncioConnection, ASYNCIO_AVAILABLE = None, False
try:
    from cassandra.io.asyncioreactor import AsyncioConnection
    import asynctest
    ASYNCIO_AVAILABLE = True
except (ImportError, SyntaxError):
    AsyncioConnection = None
    ASYNCIO_AVAILABLE = False

from tests import connection_class
from tests.unit.io.utils import TimerCallback, TimerTestMixin

from contextlib import contextmanager
from contextvars import ContextVar, copy_context
from unittest.mock import Mock, patch

import asyncio
import socket
import threading
import unittest
import time
import weakref

skip_me = ( not ASYNCIO_AVAILABLE or
           (connection_class is not AsyncioConnection))


@unittest.skipIf(connection_class is not AsyncioConnection,
                 'not running asyncio tests; current connection_class is {}'.format(connection_class))
@unittest.skipUnless(ASYNCIO_AVAILABLE, "asyncio is not available for this runtime")
class AsyncioTimerTests(TimerTestMixin, unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        if skip_me:
            return
        cls.connection_class = AsyncioConnection
        AsyncioConnection.initialize_reactor()

    @classmethod
    def tearDownClass(cls):
        if skip_me:
            return
        if ASYNCIO_AVAILABLE and AsyncioConnection._loop:
            AsyncioConnection._loop.stop()

    @property
    def create_timer(self):
        return self.connection.create_timer

    @property
    def _timers(self):
        raise RuntimeError('no TimerManager for AsyncioConnection')

    def setUp(self):
        if skip_me:
            return
        socket_patcher = patch('socket.socket')
        self.addCleanup(socket_patcher.stop)
        socket_patcher.start()

        old_selector = AsyncioConnection._loop._selector
        AsyncioConnection._loop._selector = asynctest.TestSelector()

        def reset_selector():
            AsyncioConnection._loop._selector = old_selector

        self.addCleanup(reset_selector)

        super(AsyncioTimerTests, self).setUp()

    def test_timer_cancellation(self):
        # Various lists for tracking callback stage
        timeout = .1
        callback = TimerCallback(timeout)
        timer = self.create_timer(timeout, callback.invoke)
        timer.cancel()
        # Release context allow for timer thread to run.
        time.sleep(.2)
        # Assert that the cancellation was honored
        self.assertFalse(callback.was_invoked())


class AsyncioLoopTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        try:
            from cassandra.io import asyncioreactor
        except ImportError:
            raise unittest.SkipTest('asyncio is not available for this runtime')
        cls.reactor = asyncioreactor
        cls.connection_class = asyncioreactor.AsyncioConnection
        # use an isolated event loop since other tests may stop the shared one
        reactor_state = patch.multiple(cls.connection_class, _loop=None, _loop_calls=None, _loop_thread=None)
        reactor_state.start()
        cls.addClassCleanup(reactor_state.stop)
        cls.connection_class.initialize_reactor()
        cls.addClassCleanup(cls.stop_loop, cls.connection_class._loop, cls.connection_class._loop_thread)

    @staticmethod
    def stop_loop(loop, thread):
        loop.call_soon_threadsafe(loop.stop)
        thread.join(10)
        loop.close()
        asyncio.set_event_loop(None)

    def make_connection(self):
        client, self.server = socket.socketpair()
        self.server.settimeout(10)
        self.addCleanup(self.server.close)

        def connect_socket(connection):
            connection._socket = client

        with patch.object(self.connection_class, '_connect_socket', connect_socket), \
                patch.object(self.connection_class, '_send_options_message'):
            c = self.connection_class('1.2.3.4', cql_version='3.0.1')
        self.addCleanup(c.close)
        return c

    def read(self, length):
        data = b''
        while len(data) < length:
            received = self.server.recv(length - len(data))
            self.assertTrue(received, 'connection closed after %r' % data)
            data += received
        return data

    @contextmanager
    def blocked_loop(self):
        """
        Block the event loop thread so calls scheduled inside the context queue up.
        """
        blocked, release = threading.Event(), threading.Event()
        self.connection_class._loop.call_soon_threadsafe(lambda: (blocked.set(), release.wait(10)))
        self.assertTrue(blocked.wait(10))
        try:
            yield
        finally:
            release.set()

    def test_one_wake_up_for_waiting_calls(self):
        c = self.make_connection()
        c.out_buffer_size = 10
        messages = [bytes([letter]) * 25 for letter in b'abcdef']
        fired = threading.Event()
        canceled = Mock()

        with self.blocked_loop():
            with patch.object(c._loop, 'call_soon_threadsafe', wraps=c._loop.call_soon_threadsafe) as wake_up:
                self.connection_class.create_timer(0, canceled).cancel()
                for message in messages:
                    self.connection_class.create_timer(0, fired.set)
                    c.push(message)
                self.assertEqual(wake_up.call_count, 1)

        self.assertEqual(self.read(150), b''.join(messages))
        self.assertTrue(fired.wait(10))
        canceled.assert_not_called()

    def test_call_after_failed_call(self):
        loop = self.connection_class._loop
        raised = [ValueError('failed call'), asyncio.CancelledError()]
        errors = []
        finished = threading.Event()
        loop.set_exception_handler(lambda _, context: errors.append(context['exception']))
        self.addCleanup(loop.set_exception_handler, None)

        with self.blocked_loop():
            for error in raised:
                self.connection_class._loop_calls.add(Mock(side_effect=error))
            self.connection_class._loop_calls.add(finished.set)
        self.assertTrue(finished.wait(10))
        self.assertEqual(errors, raised)

    def test_timer_runs_in_context_of_its_creation(self):
        name = ContextVar('name')
        names = []
        finished = threading.Event()

        def callback():
            names.append(name.get())
            if len(names) == 2:
                finished.set()

        with self.blocked_loop():
            for value in ('first', 'second'):
                context = copy_context()
                context.run(name.set, value)
                context.run(self.connection_class.create_timer, 0.01, callback)
        self.assertTrue(finished.wait(10))
        self.assertEqual(names, ['first', 'second'])

    def test_fired_timer_releases_callback(self):
        fired = threading.Event()

        class Callback(object):
            def __call__(self):
                fired.set()

        callback = Callback()
        callback_ref = weakref.ref(callback)
        timer = self.connection_class.create_timer(0, callback)
        del callback
        self.assertTrue(fired.wait(10))

        # wait for one more loop turn so the loop drops its reference to the fired handle
        done = threading.Event()
        self.connection_class._loop.call_soon_threadsafe(done.set)
        self.assertTrue(done.wait(10))
        self.assertIsNone(callback_ref())
        timer.cancel()

    def test_timers_of_closed_loop(self):
        loop = asyncio.new_event_loop()
        started = self.reactor.AsyncioTimer(10, Mock(), loop)
        loop.run_until_complete(asyncio.sleep(0))
        waiting = self.reactor.AsyncioTimer(10, Mock(), loop)
        loop.close()

        errors = []

        def cancel():
            try:
                started.cancel()
                waiting.cancel()
            except Exception as exc:
                errors.append(exc)

        thread = threading.Thread(target=cancel)
        thread.start()
        thread.join(10)
        cancel()
        self.assertEqual(errors, [])

        loop_calls = self.reactor._LoopCalls(loop)
        callback = Mock()
        callback_ref = weakref.ref(callback)
        with self.assertRaises(RuntimeError):
            self.reactor.AsyncioTimer(10, callback, loop, loop_calls)
        del callback
        self.assertIsNone(callback_ref())
