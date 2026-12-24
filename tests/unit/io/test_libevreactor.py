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
import unittest

import errno
from unittest.mock import patch, Mock
import weakref
import socket
from socket import error as socket_error
import time

from cassandra import DependencyException
from cassandra.connection import Timer
try:
    from cassandra.io.libevreactor import _cleanup as libev__cleanup
    from cassandra.io.libevreactor import LibevConnection, LibevLoop
except DependencyException:
    LibevConnection = None  # noqa

from tests.unit.io.utils import ReactorTestMixin, TimerTestMixin


class LibevConnectionTest(ReactorTestMixin, unittest.TestCase):

    connection_class = LibevConnection
    socket_attr_name = '_socket'
    null_handle_function_args = None, 0

    def setUp(self):
        if LibevConnection is None:
            raise unittest.SkipTest('libev does not appear to be installed correctly')
        LibevConnection.initialize_reactor()

        # we patch here rather than as a decorator so that the Mixin can avoid
        # specifying patch args to test methods
        patchers = [patch(obj) for obj in
                    ('socket.socket',
                     'cassandra.io.libevwrapper.IO',
                     'cassandra.io.libevreactor.LibevLoop.maybe_start'
                     )]
        # isolate from the global loop, whose thread may already be running
        patchers.append(patch('cassandra.io.libevreactor._global_loop', LibevLoop()))
        for p in patchers:
            self.addCleanup(p.stop)
        for p in patchers:
            p.start()

    def test_watchers_are_finished(self):
        """
        Test for asserting that watchers are closed in LibevConnection

        This test simulates a process termination without calling cluster.shutdown(), which would trigger
        _global_loop._cleanup. It will check the watchers have been closed
        Finally it will restore the LibevConnection reactor so it doesn't affect
        the rest of the tests

        @since 3.10
        @jira_ticket PYTHON-747
        @expected_result the watchers are closed

        @test_category connection
        """
        from cassandra.io.libevreactor import _global_loop
        with patch.object(_global_loop, "_thread"),\
             patch.object(_global_loop, "notify"):

            self.make_connection()

            # We have to make a copy because the connections shouldn't
            # be alive when we verify them
            live_connections = set(_global_loop._live_conns)

            # This simulates the process ending without cluster.shutdown()
            # being called, then with atexit _cleanup for libevreactor would
            # be called
            libev__cleanup(_global_loop)
            for conn in live_connections:
                self.assertTrue(conn._write_watcher.stop.mock_calls)
                self.assertTrue(conn._read_watcher.stop.mock_calls)

        _global_loop._shutdown = False

    def test_write_without_waiting_for_the_socket(self):
        from cassandra.io.libevreactor import _global_loop
        c = self.make_connection()
        _global_loop._loop_will_run(None)
        send = c._socket.send
        send.reset_mock()
        c._write_watcher.start.reset_mock()

        c.push(b'message')
        with patch.object(_global_loop, '_notifier') as notifier:
            _global_loop._loop_will_run(None)
            send.assert_called_once_with(b'message')
            c._write_watcher.start.assert_not_called()
            notifier.send.assert_not_called()

            # socket send buffer full
            send.side_effect = socket_error(errno.EAGAIN, 'busy')
            c.push(b'other')
            _global_loop._loop_will_run(None)
            c._write_watcher.start.assert_called_once_with()

            # socket writable again
            send.side_effect = lambda data: len(data)
            c.handle_write(None, 0)
            send.assert_called_with(b'other')
            _global_loop._loop_will_run(None)
            c._write_watcher.stop.assert_called_once_with()

    def test_error_in_write_of_one_connection(self):
        from cassandra.io.libevreactor import _global_loop
        connections = [self.make_connection() for _ in range(3)]
        _global_loop._loop_will_run(None)

        callback = Mock()
        _global_loop.add_timer(Timer(0, callback))
        for c in connections:
            c._socket = Mock()
            c._socket.send.side_effect = lambda data: len(data)
            c.push(b'message')
        failed = connections[1]
        failed._socket.send.side_effect = ValueError('unexpected')

        with self.assertLogs('cassandra.io.libevreactor', 'ERROR'):
            _global_loop._loop_will_run(None)
        self.assertEqual([c.is_defunct for c in connections], [False, True, False])
        self.assertIsInstance(failed.last_error, ValueError)
        for c in (connections[0], connections[2]):
            c._socket.send.assert_called_once_with(b'message')
        callback.assert_called_once_with()

        _global_loop._loop_will_run(None)
        failed._socket.send.assert_called_once()

    def test_no_write_watcher_for_connection_closed_by_write(self):
        from cassandra.io.libevreactor import _global_loop
        c = self.make_connection()
        _global_loop._loop_will_run(None)
        c._write_watcher.start.reset_mock()
        write_watcher = c._write_watcher

        c.out_buffer_size = 4
        c._socket.send.side_effect = socket_error(errno.EPIPE, 'broken')
        c.push(b'several chunks')
        _global_loop._loop_will_run(None)
        self.assertTrue(c.is_closed)
        self.assertTrue(c.deque)
        write_watcher.start.assert_not_called()

    def test_overridden_handle_write_waits_for_the_socket(self):
        from cassandra.io.libevreactor import _global_loop

        class OtherConnection(LibevConnection):
            handle_write = Mock()

        with patch.object(self, 'connection_class', OtherConnection):
            c = self.make_connection()
        c._write_watcher = Mock()
        _global_loop._loop_will_run(None)
        c._write_watcher.start.assert_called_once_with()
        c.handle_write.assert_not_called()


class LibevLoopTest(unittest.TestCase):

    def setUp(self):
        if LibevConnection is None:
            raise unittest.SkipTest('libev does not appear to be installed correctly')

    def test_timer_wakes_up_loop_only_if_it_is_the_next(self):
        loop = LibevLoop()
        loop._notifier = Mock()

        timers = []

        def wakes_up(timeout):
            loop._notifier.reset_mock()
            timers.append(Timer(timeout, Mock()))
            loop.add_timer(timers[-1])
            return loop._notifier.send.called

        self.assertTrue(wakes_up(10))
        loop._loop_will_run(None)
        self.assertFalse(wakes_up(20))
        self.assertTrue(wakes_up(5))
        loop._loop_will_run(None)

        # _loop_timer remains armed for the earlier canceled deadline
        for timer in timers:
            timer.cancel()
        loop._loop_will_run(None)
        self.assertFalse(wakes_up(15))
        self.assertTrue(wakes_up(1))

        for timer in timers:
            timer.cancel()
        loop._on_loop_timer()
        self.assertTrue(wakes_up(15))

        # system clock jumps while the loop is waiting
        loop._loop_will_run(None)
        system_time = time.time
        for step in (3600, -3600):
            with self.subTest(step=step), patch('time.time', lambda: system_time() + step):
                self.assertTrue(wakes_up(1))
                self.assertFalse(wakes_up(20))


class LibevTimerPatcher(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        if LibevConnection is None:
            raise unittest.SkipTest('libev does not appear to be installed correctly')
        cls.patchers = [
            patch('socket.socket', spec=socket.socket),
            patch('cassandra.io.libevwrapper.IO')
        ]
        mock_socket, _ = [p.start() for p in cls.patchers]
        # configure send before connection creation; the loop thread may write immediately
        mock_socket.return_value.send.side_effect = lambda x: len(x)

    @classmethod
    def tearDownClass(cls):
        for p in cls.patchers:
            try:
                p.stop()
            except:
                pass


class LibevTimerTest(TimerTestMixin, LibevTimerPatcher):
    connection_class = LibevConnection

    @property
    def create_timer(self):
        return self.connection.create_timer

    @property
    def _timers(self):
        from cassandra.io.libevreactor import _global_loop
        return _global_loop._timers

    def make_connection(self):
        return LibevConnection('1.2.3.4', cql_version='3.0.1')

    def setUp(self):
        if LibevConnection is None:
            raise unittest.SkipTest('libev does not appear to be installed correctly')

        LibevConnection.initialize_reactor()
        super(LibevTimerTest, self).setUp()
